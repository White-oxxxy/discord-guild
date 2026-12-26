import asyncio
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from confluent_kafka import Producer
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError
from dishka import AsyncContainer
from faststream.confluent.message import KafkaMessage
from sqlalchemy import select

from src.application.command.coverage.check import HistoryCoverageCheck
from src.bootstrap.consumer import start_consumer
from src.bootstrap.ioc.container import create_container
from src.bootstrap.quarantine import run_quarantine
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.barriers import (
    BarrierReconciler,
)
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    KafkaRecord,
    QuarantineStatus,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
)
from src.infra.db.session import WriteSession
from tests.factories.observations import member_update


async def _covers_checkpoint(
    request: AsyncContainer, checkpoint: CollectionCoverageChangedIntegrationEvent
) -> bool:
    store = await request.get(EventStore)
    check = await request.get(HistoryCoverageCheck)
    key = StreamKey(
        aggregate_type=AggregateType.GUILD_HISTORY_COVERAGE,
        guild_id=checkpoint.guild_id,
        entity_id=checkpoint.activity_family,
    )
    identity = await store.find_stream(key)
    assert identity is not None
    coverage = GuildHistoryCoverageAggregate.rehydrate(await store.load(identity))

    return await check.covers(
        coverage,
        start_at=checkpoint.tracking_started_at,
        end_at=checkpoint.checked_through_at,
    )


async def _retry_until_committed(
    app: AsyncContainer,
    offsets: AIOKafkaConsumer,
    partition: TopicPartition,
    expected: int,
) -> None:
    stop = asyncio.Event()

    async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
        tasks.create_task(run_quarantine(app, stop))
        try:
            while await offsets.committed(partition) != expected:
                await asyncio.sleep(0.1)
        finally:
            stop.set()


@pytest.mark.migrated_queue
@pytest.mark.parametrize("transport_generation", [".g4"])
async def test_consumer_nacks_until_recovery_then_confirms_the_same_record(
    kafka: str,
    incoming_group: str,
    collector_record: KafkaRecord,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    config_path: Path,
    queue_request: AsyncContainer,
) -> None:
    with config_path.open("a") as config:
        config.write("""
[kafka.quarantine]
poll_interval_seconds = 1
initial_delay_seconds = 1
""")

    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    reconciler = await queue_request.get(BarrierReconciler)
    partition = TopicPartition(collector_record.topic, collector_record.partition)
    offsets = AIOKafkaConsumer(bootstrap_servers=kafka, group_id=incoming_group)
    repeated = asyncio.Event()
    nacks: list[int | None] = []
    nack = KafkaMessage.nack
    checkpoint = replace(coverage_changed, stream_position=1, gap=None)

    async def record_nack(message: KafkaMessage) -> None:
        raw = message.raw_message
        assert not isinstance(raw, tuple)
        await nack(message)
        nacks.append(raw.offset())

        if len(nacks) == 2:
            repeated.set()

    async with create_container(process="consumer") as app, offsets:
        assert (await offsets.end_offsets([partition]))[partition] == 0
        codec = await app.get(KafkaRecordCodec)
        native = codec.decode(collector_record)
        producer = Producer({"bootstrap.servers": kafka})

        with (
            patch.object(KafkaMessage, "nack", record_nack),
            patch.object(
                AsyncSchemaRegistryClient,
                "get_schema",
                side_effect=SchemaRegistryError(404, 40403, "Schema not found"),
            ) as missing,
        ):
            await start_consumer(app)
            producer.produce(
                collector_record.topic,
                value=native.value(),
                key=native.key(),
                headers=native.headers(),
            )
            assert await asyncio.to_thread(producer.flush, 10) == 0

            await asyncio.wait_for(repeated.wait(), timeout=20)
            assert nacks[:2] == [0, 0]
            missing.assert_awaited_once()
            assert await offsets.committed(partition) is None

            async with session.begin():
                waiting = await quarantine.find(collector_record)
                assert waiting is not None
                assert waiting.record == collector_record
                assert waiting.status is QuarantineStatus.WAITING
                assert waiting.attempts == waiting.version == 0
                assert await session.scalar(
                    select(InboxProcessingBarrierModel.awaiting_route)
                )
                assert await session.scalar(select(InboxDeliveryModel.id)) is None
                await inbox.add(checkpoint, subscription=InboxSubscription.COMMAND)

            assert await commands.process_next() is MessageStatus.PROCESSED

            async with session.begin():
                assert not await _covers_checkpoint(queue_request, checkpoint)
                assert (
                    await session.scalar(
                        select(DirectoryProgressModel.applied_position)
                    )
                    is None
                )

            assert await commands.process_next() is None

        await _retry_until_committed(app, offsets, partition, 1)

        assert (await offsets.end_offsets([partition]))[partition] == 1

    async with session.begin():
        entry = await quarantine.find(collector_record)
        assert entry is not None
        assert entry.id == waiting.id
        assert entry.status is QuarantineStatus.ADMITTED
        assert entry.attempts == entry.version == 1
        assert entry.admitted_event_id == quarantined_member.event_id

        barrier = (await session.scalars(select(InboxProcessingBarrierModel))).one()
        assert barrier.scope is BarrierScope.GUILD
        assert not barrier.awaiting_route
        assert barrier.scope_key == quarantined_member.guild_id
        assert barrier.first_blocked_position == 1
        assert barrier.command_delivery_id is not None

        deliveries = await session.scalars(
            select(InboxDeliveryModel.subscription).where(
                InboxDeliveryModel.event_id == quarantined_member.event_id
            )
        )
        assert sorted(deliveries) == sorted(
            [InboxSubscription.COMMAND, InboxSubscription.EVIDENCE]
        )
        assert not await _covers_checkpoint(queue_request, checkpoint)
        await inbox.add(
            member_update(quarantined_member), subscription=InboxSubscription.COMMAND
        )

    assert await commands.process_next() is MessageStatus.PROCESSED
    await reconciler.process_page(cursor=None, size=10, stop=asyncio.Event())
    assert await commands.process_next() is None

    async with session.begin():
        assert (
            await session.scalar(select(DirectoryProgressModel.applied_position)) == 1
        )
        assert not await _covers_checkpoint(queue_request, checkpoint)

    assert await evidence.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert not await _covers_checkpoint(queue_request, checkpoint)

    await reconciler.process_page(cursor=None, size=10, stop=asyncio.Event())

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert await _covers_checkpoint(queue_request, checkpoint)
        assert (
            await session.scalar(select(DirectoryProgressModel.applied_position)) == 1
        )

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert await _covers_checkpoint(queue_request, checkpoint)
        assert (
            await session.scalar(select(DirectoryProgressModel.applied_position)) == 2
        )


@pytest.mark.parametrize("transport_generation", [".g5"])
async def test_manual_record_keeps_its_offset_and_following_record_on_restart(
    kafka: str,
    incoming_group: str,
    collector_record: KafkaRecord,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    partition = TopicPartition(collector_record.topic, collector_record.partition)
    offsets = AIOKafkaConsumer(bootstrap_servers=kafka, group_id=incoming_group)
    poison = replace(collector_record, payload=None)
    headers = KafkaRecordCodec().decode(collector_record).headers()
    producer = Producer({"bootstrap.servers": kafka})
    nacked = asyncio.Event()
    nack = KafkaMessage.nack

    async def record_nack(message: KafkaMessage) -> None:
        await nack(message)
        nacked.set()

    async with offsets:
        assert (await offsets.end_offsets([partition]))[partition] == 0

        for source in (poison, collector_record):
            producer.produce(
                source.topic,
                value=source.payload,
                key=source.key,
                headers=headers,
            )

        assert await asyncio.to_thread(producer.flush, 10) == 0
        assert (await offsets.end_offsets([partition]))[partition] == 2

        with patch.object(KafkaMessage, "nack", record_nack):
            async with create_container(process="consumer") as first:
                await start_consumer(first)
                await asyncio.wait_for(nacked.wait(), timeout=20)
                assert await offsets.committed(partition) is None

            async with session.begin():
                entry = await quarantine.find(poison)
                assert entry is not None
                assert entry.status is QuarantineStatus.MANUAL
                assert entry.next_attempt_at is None
                assert entry.record.payload is None
                assert entry.attempts == entry.version == 0

            nacked.clear()
            with patch.object(CollectorRecordDecoder, "decode") as decode:
                async with create_container(process="consumer") as second:
                    await start_consumer(second)
                    await asyncio.wait_for(nacked.wait(), timeout=20)

                decode.assert_not_awaited()

        assert await offsets.committed(partition) is None

    async with session.begin():
        assert await quarantine.find(poison) == entry
        assert await session.scalar(select(InboxDeliveryModel.id)) is None
        assert (
            await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        ).all() == [entry.id]
