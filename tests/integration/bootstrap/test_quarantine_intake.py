import asyncio
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from confluent_kafka import Producer
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError
from dishka import AsyncContainer
from faststream.confluent import KafkaBroker
from faststream.confluent.message import KafkaMessage
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine

from src.application.command.coverage.check import HistoryCoverageCheck
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.bootstrap.commands import InboxRunner
from src.bootstrap.consumer import start_consumer
from src.bootstrap.ioc.container import create_container
from src.bootstrap.quarantine import run_quarantine
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.exception.review import (
    BarrierReviewDeniedException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.ports.review import (
    BarrierResolution,
    BarrierReviewReader,
)
from src.infra.adapters.inbox_outbox.processors.barriers import (
    BarrierReconciler,
    BarrierSignal,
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
from src.infra.adapters.inbox_outbox.review.types import BarrierReviewReason
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.adapters.message_broker.schema_registry import SchemaRegistryCodec
from src.infra.adapters.message_broker.topology import KafkaRoutes
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import WriteSession
from tests.factories.barrier_review import confirm_review
from tests.factories.observations import member_update
from tests.ioc.database import engine_provider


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


@pytest.mark.migrated_queue(reuse_schema=True)
@pytest.mark.parametrize("transport_generation", [".g4"])
async def test_consumer_nacks_until_recovery_then_confirms_the_same_record(
    kafka: str,
    initialized_incoming_group: str,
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
    offsets = AIOKafkaConsumer(
        bootstrap_servers=kafka, group_id=initialized_incoming_group
    )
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
            assert await offsets.committed(partition) == 0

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


@pytest.mark.migrated_queue(reuse_schema=True)
@pytest.mark.parametrize(
    ("transport_generation", "scope", "reason"),
    [
        (".g7", BarrierScope.PARTITION, BarrierReviewReason.AUTOMATIC),
        (".g8", BarrierScope.GUILD, BarrierReviewReason.AUTOMATIC),
        (".g9", BarrierScope.PARTITION, BarrierReviewReason.DUPLICATE_CHECKPOINT),
    ],
)
async def test_duplicate_recovers_after_a_consumer_restart(
    kafka: str,
    initialized_incoming_group: str,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    config_path: Path,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    scope: BarrierScope,
    reason: BarrierReviewReason,
) -> None:
    with config_path.open("a") as config:
        config.write("""
[kafka.quarantine]
poll_interval_seconds = 1
initial_delay_seconds = 1
""")

    session = await queue_request.get(WriteSession)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    positions = await queue_request.get(DirectoryPositionReader)
    event = (
        quarantined_member
        if scope is BarrierScope.GUILD
        else replace(coverage_changed, gap=None)
    )

    if reason is BarrierReviewReason.DUPLICATE_CHECKPOINT:
        seed = await queue_request.get(Inbox)
        previous = replace(event, event_id=uuid4())

        async with session.begin():
            await seed.add(previous, subscription=InboxSubscription.COMMAND)

        assert await commands.process_next() is MessageStatus.PROCESSED

    headers = {
        "event_id": str(event.event_id),
        "event_version": "1",
        "event_type": event.event_type,
        "source_context": event.source_context,
    }
    history = select(DomainEventModel.event_id).order_by(DomainEventModel.event_id)
    inbox = select(InboxDeliveryModel.id).order_by(InboxDeliveryModel.id)
    outbox = select(OutboxMessageModel.id).order_by(OutboxMessageModel.id)

    async def confirmed() -> bool:
        if isinstance(event, GuildMemberObservedIntegrationEvent):
            return (
                await positions.confirmed_position(event.guild_id)
                == event.stream_position
            )

        return await _covers_checkpoint(queue_request, event)

    async with AIOKafkaConsumer(
        bootstrap_servers=kafka, group_id=initialized_incoming_group
    ) as offsets:
        async with create_container(process="consumer") as first:
            routes = await first.get(KafkaRoutes)
            router = await first.get(KafkaEventRouter)
            registry = await first.get(AsyncSchemaRegistryClient)
            logical, key = router.route(event)
            topic = routes.physical(logical)
            partition = TopicPartition(topic, 0)
            codec = SchemaRegistryCodec(registry, auto_register=True)
            body = await codec.encode(topic, event)
            assert (await offsets.end_offsets([partition]))[partition] == 0

            await start_consumer(first)
            broker = await first.get(KafkaBroker)
            await broker.publish(body, topic=topic, key=key.encode(), headers=headers)

            async with asyncio.timeout(20):
                while await offsets.committed(partition) != 1:
                    await asyncio.sleep(0.1)

        assert await commands.process_next() is MessageStatus.PROCESSED

        if scope is BarrierScope.GUILD:
            assert await evidence.process_next() is MessageStatus.PROCESSED

        async with session.begin():
            assert await confirmed()
            original = (await session.scalars(history)).all()
            deliveries = (await session.scalars(inbox)).all()
            publications = (await session.scalars(outbox)).all()
            assert original
            assert len(deliveries) == (
                2
                if scope is BarrierScope.GUILD
                or reason is BarrierReviewReason.DUPLICATE_CHECKPOINT
                else 1
            )

        async with create_container(process="consumer") as second:
            await start_consumer(second)
            broker = await second.get(KafkaBroker)

            with patch.object(
                AsyncSchemaRegistryClient,
                "get_schema",
                side_effect=SchemaRegistryError(404, 40403, "Schema not found"),
            ) as missing:
                await broker.publish(
                    body, topic=topic, key=key.encode(), headers=headers
                )

                async with asyncio.timeout(20):
                    while True:
                        async with session.begin():
                            status = await session.scalar(
                                select(KafkaQuarantineModel.status)
                            )

                        if status is QuarantineStatus.WAITING:
                            break

                        await asyncio.sleep(0.1)

                missing.assert_awaited_once()
                assert await offsets.committed(partition) == 1

            await _retry_until_committed(second, offsets, partition, 2)

    assert await commands.process_next() is None
    assert await evidence.process_next() is None

    async with session.begin():
        assert (
            await session.scalar(select(KafkaQuarantineModel.status))
            is QuarantineStatus.ADMITTED
        )
        barrier = (await session.scalars(select(InboxProcessingBarrierModel))).one()
        assert barrier.scope is scope
        assert barrier.command_delivery_id is None
        assert not await confirmed()

    reader = await queue_request.get(BarrierReviewReader)
    review = await reader.get(barrier.id)
    assert review is not None and review.reason is reason

    if reason is BarrierReviewReason.DUPLICATE_CHECKPOINT:
        adapter = await queue_request.get(BarrierResolution)

        with pytest.raises(BarrierReviewDeniedException):
            await adapter.confirm(confirm_review(review))

        reconciler = await queue_request.get(BarrierReconciler)
        await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())

        assert await reader.get(barrier.id) == review

        async with session.begin():
            assert not await confirmed()
            assert (await session.scalars(history)).all() == original
            assert (await session.scalars(inbox)).all() == deliveries
            assert (await session.scalars(outbox)).all() == publications

        return

    stop = asyncio.Event()

    async with (
        create_container(engine_provider(migration_engine)) as app,
        asyncio.timeout(10),
        asyncio.TaskGroup() as tasks,
    ):
        assert not (await app.get(BarrierSignal)).is_set()
        runner = InboxRunner(app=app, settings=await app.get(InboxSettings))
        tasks.create_task(runner.run(stop))

        try:
            while True:
                async with session.begin():
                    if await confirmed():
                        break

                await asyncio.sleep(0.1)
        finally:
            stop.set()

    async with session.begin():
        assert await confirmed()
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert (await session.scalars(history)).all() == original
        assert (await session.scalars(inbox)).all() == deliveries
        assert (await session.scalars(outbox)).all() == publications


@pytest.mark.parametrize("transport_generation", [".g5"])
async def test_manual_record_keeps_its_offset_and_following_record_on_restart(
    kafka: str,
    initialized_incoming_group: str,
    collector_record: KafkaRecord,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    partition = TopicPartition(collector_record.topic, collector_record.partition)
    offsets = AIOKafkaConsumer(
        bootstrap_servers=kafka, group_id=initialized_incoming_group
    )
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
                assert await offsets.committed(partition) == 0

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

        assert await offsets.committed(partition) == 0

    async with session.begin():
        assert await quarantine.find(poison) == entry
        assert await session.scalar(select(InboxDeliveryModel.id)) is None
        assert (
            await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        ).all() == [entry.id]
