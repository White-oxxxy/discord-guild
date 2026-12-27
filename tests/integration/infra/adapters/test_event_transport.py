import asyncio
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from confluent_kafka import Message
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from dishka import AsyncContainer
from faststream.confluent import KafkaBroker
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.consumer import start_consumer
from src.bootstrap.ioc.container import create_container
from src.bootstrap.transport import run_outbox
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.adapters.outbox import SQLAlchemyOutboxAdapter
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantineAdmissionException,
)
from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.outbox import OutboxProcessor
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.exception import (
    InvalidKafkaHeadersException,
    InvalidKafkaRecordException,
    KafkaTopologyMismatchException,
    SchemaNotFoundException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.discord_profile import (
    DiscordProfileSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildMemberRoleRecordedIntegrationEvent,
    GuildMembershipRecordedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMembershipEndedIntegrationEvent,
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_role import (
    GuildRoleSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.producer import GuildKafkaProducer
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.adapters.message_broker.schema_registry import SchemaRegistryCodec
from src.infra.db.convertors.outbox import OutboxMessageModelConvertor
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel


async def test_consumer_persists_before_ack(
    kafka: str,
    initialized_incoming_group: str,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    event = replace(member_observed, joined_at=member_observed.observed_at)
    session = await queue_request.get(AsyncSession)
    first_attempt = asyncio.Event()
    release = asyncio.Event()
    original_add = SQLAlchemyInboxAdapter.add_if_new

    async def fail_once(
        inbox: SQLAlchemyInboxAdapter,
        event: BaseIntegrationEvent,
        *,
        subscription: InboxSubscription,
    ) -> bool:
        inserted = await original_add(inbox, event, subscription=subscription)

        if not first_attempt.is_set():
            first_attempt.set()
            await release.wait()
            raise RuntimeError("Simulated rollback before commit")

        return inserted

    monkeypatch.setattr(SQLAlchemyInboxAdapter, "add_if_new", fail_once)
    offsets = AIOKafkaConsumer(
        bootstrap_servers=kafka, group_id=initialized_incoming_group
    )

    async with create_container(process="consumer") as app, offsets:
        registry = await app.get(AsyncSchemaRegistryClient)
        codec = SchemaRegistryCodec(registry, auto_register=True)
        topic, key = KafkaEventRouter().route(event)
        topic += ".g2"
        body = await codec.encode(topic, event)
        partition = TopicPartition(topic, 0)
        start = (await offsets.end_offsets([partition]))[partition]
        await start_consumer(app)
        broker = await app.get(KafkaBroker)

        headers = {
            "event_id": str(event.event_id),
            "event_version": "1",
            "event_type": event.event_type,
            "source_context": event.source_context,
        }

        for delivery in (1, 2):
            await broker.publish(body, topic=topic, key=key.encode(), headers=headers)

            async with asyncio.timeout(25):
                if delivery == 1:
                    try:
                        await first_attempt.wait()
                        assert await offsets.committed(partition) == start
                    finally:
                        release.set()

                while await offsets.committed(partition) != start + delivery:
                    await asyncio.sleep(0.1)

        raw: list[tuple[str, bytes | str | None]] = [
            (name, value.encode()) for name, value in headers.items()
        ]
        async with app() as request:
            handler = await request.get(CollectorConsumer)
            generation = await (await app.get(KafkaAssignment)).admit(topic, 0)

            with pytest.raises(InvalidKafkaRecordException):
                await handler.consume(
                    Message(topic, 0, start, b"wrong", body, raw), generation=generation
                )

            wrong_id = [
                (name, str(uuid4()).encode() if name == "event_id" else value)
                for name, value in raw
            ]
            with pytest.raises(InvalidKafkaRecordException):
                await handler.consume(
                    Message(topic, 0, start, key.encode(), body, wrong_id),
                    generation=generation,
                )

            conflicting = await codec.encode(topic, replace(event, user_id="99"))
            with pytest.raises(QuarantineAdmissionException):
                await handler.consume(
                    Message(topic, 0, start, key.encode(), conflicting, raw),
                    generation=generation,
                )

            unknown = body[:1] + (2**31 - 1).to_bytes(4, "big") + body[5:]
            with pytest.raises(SchemaNotFoundException):
                await handler.consume(
                    Message(topic, 0, start, key.encode(), unknown, raw),
                    generation=generation,
                )

        async with session.begin():
            deliveries = await session.scalars(
                select(InboxDeliveryModel.subscription).where(
                    InboxDeliveryModel.event_id == event.event_id
                )
            )
            assert sorted(deliveries) == sorted(
                [InboxSubscription.COMMAND, InboxSubscription.EVIDENCE]
            )


@pytest.mark.parametrize("duplicate", [False, True])
async def test_collector_validation_after_quarantine(
    incoming_group: str,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    duplicate: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    quarantine = await queue_request.get(Quarantine)
    topic, key = KafkaEventRouter().route(member_observed)
    topic += ".g2"

    async with create_container(process="consumer") as app:
        registry = await app.get(AsyncSchemaRegistryClient)
        codec = SchemaRegistryCodec(registry, auto_register=True)
        body = await codec.encode(topic, member_observed)
        decoder = await app.get(CollectorRecordDecoder)
        records = await app.get(KafkaRecordCodec)

        fields: list[tuple[str, bytes | str | None]] = [
            ("event_id", str(member_observed.event_id).encode()),
            ("event_type", member_observed.event_type.encode()),
            ("source_context", b"Collector"),
            ("event_version", b"1"),
        ]
        if duplicate:
            fields.append(("event_id", None))

        original = Message(topic, 0, 0, key.encode(), body, fields)
        record = records.encode(
            original,
            cluster_id="cluster",
            topic_id="generation",
            consumer_group=incoming_group,
        )

        async with session.begin():
            entry = await quarantine.register(
                record,
                error_code="schema",
                barriers=(ProcessingBarrier(scope=BarrierScope.PARTITION),),
            )

        async with session.begin():
            saved = await quarantine.get(entry.id)
            assert saved is not None

        for message in (original, records.decode(saved.record)):
            if duplicate:
                with pytest.raises(InvalidKafkaHeadersException):
                    await decoder.decode(message)
            else:
                assert await decoder.decode(message) == member_observed

        async with session.begin():
            assert await session.scalar(select(InboxDeliveryModel.id)) is None


async def test_only_allowed_outbox_events_are_published(
    kafka: str,
    outgoing_group: str,
    queue_request: AsyncContainer,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
    audit_departure: GuildMembershipEndedIntegrationEvent,
    profile_snapshot: DiscordProfileSnapshotIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    outbox = await queue_request.get(Outbox)
    fact = GuildMembershipRecordedIntegrationEvent(
        aggregate_id=member_snapshot.aggregate_id,
        aggregate_version=1,
        guild_id="11",
        user_id="22",
        membership_id=member_snapshot.membership_id,
        fact_id=uuid4(),
        revision=1,
        stream_position=1,
        observation_id=uuid4(),
        source="gateway",
        delivery="live",
        observed_at=member_snapshot.valid_from,
        retracted=False,
        action="joined",
    )
    role = GuildMemberRoleRecordedIntegrationEvent(
        aggregate_id=fact.aggregate_id,
        aggregate_version=2,
        guild_id="11",
        user_id="22",
        membership_id=fact.membership_id,
        fact_id=uuid4(),
        revision=1,
        stream_position=2,
        observation_id=fact.observation_id,
        source="gateway",
        delivery="live",
        observed_at=fact.observed_at,
        retracted=False,
        role_id="33",
        action="assigned",
    )

    held = (fact, role, member_snapshot, audit_departure)

    async with session.begin():
        await outbox.add_many((*held, profile_snapshot))

    topic, key = KafkaEventRouter().route(profile_snapshot)
    topic += ".g2"
    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=kafka, auto_offset_reset="earliest"
    )
    async with create_container(process="outbox") as app, consumer:
        codec = await app.get(SchemaRegistryCodec)
        registration = SchemaRegistryCodec(codec.client, auto_register=True)
        await registration.encode(topic, profile_snapshot)
        await app.get(KafkaBroker)

        with (
            patch.object(
                GuildKafkaProducer,
                "check_cluster",
                side_effect=[None, KafkaTopologyMismatchException()],
            ),
            pytest.raises(KafkaTopologyMismatchException),
        ):
            await run_outbox(app, asyncio.Event())

        async with session.begin():
            status = await session.scalar(
                select(OutboxMessageModel.status).where(
                    OutboxMessageModel.event_id == profile_snapshot.event_id
                )
            )
            assert status == MessageStatus.PENDING

        async with app() as request:
            processor = await request.get(OutboxProcessor)
            with (
                patch.object(
                    SQLAlchemyOutboxAdapter,
                    "mark_as_published",
                    side_effect=ConnectionError,
                ),
                pytest.raises(ConnectionError),
            ):
                await processor.process_next()

        async with session.begin():
            status = await session.scalar(
                select(OutboxMessageModel.status).where(
                    OutboxMessageModel.event_id == profile_snapshot.event_id
                )
            )
            assert status == MessageStatus.PENDING

        async with app() as request:
            processor = await request.get(OutboxProcessor)
            assert await processor.process_next() == MessageStatus.PUBLISHED
            assert await processor.process_next() is None

        async with asyncio.timeout(15):
            first = await consumer.getone()
            received = await consumer.getone()

        assert first.value == received.value
        assert first.key == received.key
        assert dict(first.headers)["event_id"] == dict(received.headers)["event_id"]
        assert received.key == key.encode()
        assert isinstance(received.value, bytes)
        assert (
            dict(received.headers)["event_id"]
            == str(profile_snapshot.event_id).encode()
        )
        assert (
            await codec.decode(topic, received.value, type(profile_snapshot))
            == profile_snapshot
        )

        async with session.begin():
            pending = await session.scalars(
                select(OutboxMessageModel.event_id).where(
                    OutboxMessageModel.status == MessageStatus.PENDING
                )
            )
            assert set(pending) == {event.event_id for event in held}


async def test_legacy_exit_stays_pending_without_blocking_role_delivery(
    outgoing_group: str,
    queue_request: AsyncContainer,
    audit_departure: GuildMembershipEndedIntegrationEvent,
    transport_generation: str,
) -> None:
    session = await queue_request.get(AsyncSession)
    mapper = await queue_request.get(OutboxEventMapper)
    outbox = await queue_request.get(Outbox)

    legacy = mapper.to_message(audit_departure)
    legacy.payload["end_reason"] = "reconciliation"
    legacy.payload.pop("sync_id", None)
    role = GuildRoleSnapshotIntegrationEvent(
        aggregate_id=str(uuid4()),
        aggregate_version=1,
        guild_id=audit_departure.guild_id,
        role_id="33",
        name="Moderators",
        position=0,
        valid_from=audit_departure.end_observed_at,
    )

    async with session.begin():
        session.add(OutboxMessageModelConvertor.to_orm(legacy))
        await outbox.add(role)

    topic, _ = KafkaEventRouter().route(role)

    async with create_container(process="outbox") as app:
        codec = await app.get(SchemaRegistryCodec)
        registration = SchemaRegistryCodec(codec.client, auto_register=True)
        await registration.encode(topic + transport_generation, role)

        async with app() as request:
            processor = await request.get(OutboxProcessor)
            assert await processor.process_next() == MessageStatus.PUBLISHED
            assert await processor.process_next() is None

    async with session.begin():
        rows = await session.scalars(select(OutboxMessageModel))
        messages = {row.event_id: row for row in rows}

        assert messages[role.event_id].status == MessageStatus.PUBLISHED
        assert messages[legacy.event_id].status == MessageStatus.PENDING
        assert messages[legacy.event_id].payload == legacy.payload
        assert messages[legacy.event_id].published_at is None


async def test_missing_schema_is_not_registered(
    outgoing_group: str,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    async with create_container(process="outbox") as app:
        codec = await app.get(SchemaRegistryCodec)
        with pytest.raises(SchemaNotFoundException):
            await codec.encode(outgoing_group, member_snapshot)


async def test_wrong_cluster_prevents_consumer_start(
    incoming_group: str, config_path: Path
) -> None:
    config_path.write_text(
        config_path.read_text().replace('cluster_id = "', 'cluster_id = "other-')
    )

    with patch.object(KafkaBroker, "start") as start:
        async with create_container(process="consumer") as app:
            with pytest.raises(KafkaTopologyMismatchException):
                await start_consumer(app)

        start.assert_not_called()


async def test_wrong_topic_blocks_outbox_before_dequeue(
    outgoing_group: str, config_path: Path
) -> None:
    config = config_path.read_text()
    first, second = [
        line for line in config.splitlines() if line.startswith("topic_id = ")
    ][:2]
    config_path.write_text(
        config.replace(first, "SWAP").replace(second, first).replace("SWAP", second)
    )

    with patch.object(OutboxProcessor, "process_next") as process:
        async with create_container(process="outbox") as app:
            with pytest.raises(KafkaTopologyMismatchException):
                await run_outbox(app, asyncio.Event())

        process.assert_not_called()
