from dataclasses import replace
from datetime import UTC, timedelta
from unittest.mock import patch

import pytest
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError
from dishka import AsyncContainer
from sqlalchemy import delete, select

from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantineAdmissionException,
    QuarantineConflictException,
    QuarantinePendingException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    KafkaRecord,
    QuarantineStatus,
)
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.exception import (
    EventDeserializationException,
    KafkaTopologyMismatchException,
    SchemaRegistryRequestException,
    SchemaRegistryUnavailableException,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import WriteSession


@pytest.mark.parametrize(
    "failure,code",
    [
        ("missing_key", "InvalidKafkaRecordException"),
        ("wrong_key", "InvalidKafkaRecordException"),
        ("tombstone", "InvalidKafkaRecordException"),
        ("empty", "InvalidKafkaRecordException"),
        ("invalid_frame", "InvalidKafkaRecordException"),
        ("invalid_protobuf", "InvalidKafkaRecordException"),
        ("duplicate", "InvalidKafkaHeadersException"),
        ("unknown", "IntegrationEventNotRegisteredException"),
        ("schema", "SchemaNotFoundException"),
    ],
)
async def test_consumer_preserves_rejection_once_without_spending_retry_budget(
    queue_request: AsyncContainer,
    consumer_app: AsyncContainer,
    collector_record: KafkaRecord,
    assigned_generation: int,
    failure: str,
    code: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    records = await consumer_app.get(KafkaRecordCodec)
    body = collector_record.payload
    assert body is not None

    match failure:
        case "missing_key":
            source = replace(collector_record, key=None)

        case "wrong_key":
            source = replace(collector_record, key=b"private-key")

        case "tombstone":
            source = replace(collector_record, payload=None)

        case "empty":
            source = replace(collector_record, payload=b"")

        case "invalid_frame":
            source = replace(collector_record, payload=b"private-data")

        case "invalid_protobuf":
            source = replace(collector_record, payload=body + b"\x80")

        case "duplicate" | "unknown":
            message = records.decode(collector_record)
            headers = message.headers()
            assert isinstance(headers, list)

            if failure == "unknown":
                headers = [item for item in headers if item[0] != "event_type"]

            message.set_headers([*headers, ("event_type", b"private-event")])
            source = records.encode(
                message,
                cluster_id=collector_record.cluster_id,
                topic_id=collector_record.topic_id,
                consumer_group=collector_record.consumer_group,
            )

        case "schema":
            missing = body[:1] + (2**31 - 1).to_bytes(4, "big") + body[5:]
            source = replace(collector_record, payload=missing)

        case _:
            pytest.fail(failure)

    async with consumer_app() as request:
        handler = await request.get(CollectorConsumer)

        with pytest.raises(QuarantinePendingException):
            await handler.consume(
                records.decode(source), generation=assigned_generation
            )

    async with session.begin():
        entry = await quarantine.find(source)
        assert entry is not None
        assert entry.record == source
        assert entry.error_code == code
        assert entry.attempts == entry.version == 0

        if failure in ("unknown", "schema"):
            assert entry.status is QuarantineStatus.WAITING
            assert entry.next_attempt_at is not None
            created = await session.scalar(select(KafkaQuarantineModel.created_at))
            assert created is not None
            assert entry.next_attempt_at == created.replace(tzinfo=UTC) + timedelta(
                seconds=30
            )

        else:
            assert entry.status is QuarantineStatus.MANUAL
            assert entry.next_attempt_at is None

        barrier = (await session.scalars(select(InboxProcessingBarrierModel))).one()
        assert barrier.quarantine_id == entry.id
        assert barrier.scope is BarrierScope.PARTITION
        assert barrier.awaiting_route
        assert barrier.scope_key == ""
        assert barrier.first_blocked_position is None

    async with consumer_app() as request:
        handler = await request.get(CollectorConsumer)

        with patch.object(CollectorRecordDecoder, "decode") as decode:
            with pytest.raises(QuarantinePendingException):
                await handler.consume(
                    records.decode(source), generation=assigned_generation
                )

            changed = replace(source, payload=b"changed")
            with pytest.raises(QuarantineConflictException):
                await handler.consume(
                    records.decode(changed), generation=assigned_generation
                )

            decode.assert_not_awaited()

    async with session.begin():
        assert await quarantine.find(source) == entry
        assert await session.scalar(select(InboxDeliveryModel.id)) is None

    assert "private-" not in caplog.text
    assert caplog.messages.count("Collector record quarantined") == 1


@pytest.mark.parametrize(
    "failure,error",
    [
        (SchemaRegistryError(403, -1, "private"), SchemaRegistryRequestException),
        (SchemaRegistryError(503, -1, "private"), SchemaRegistryUnavailableException),
        (RuntimeError("private"), EventDeserializationException),
    ],
)
async def test_unconfirmed_registry_failures_do_not_create_barriers(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    assigned_generation: int,
    failure: Exception,
    error: type[Exception],
) -> None:
    records = await consumer_app.get(KafkaRecordCodec)
    session = await queue_request.get(WriteSession)

    async with consumer_app() as request:
        handler = await request.get(CollectorConsumer)

        with (
            patch.object(AsyncSchemaRegistryClient, "get_schema", side_effect=failure),
            pytest.raises(error),
        ):
            await handler.consume(
                records.decode(collector_record), generation=assigned_generation
            )

    async with session.begin():
        assert await session.scalar(select(KafkaQuarantineModel.id)) is None
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert await session.scalar(select(InboxDeliveryModel.id)) is None


async def test_inbox_conflict_restricts_only_verified_guild_position(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    collector_record: KafkaRecord,
    assigned_generation: int,
) -> None:
    records = await consumer_app.get(KafkaRecordCodec)
    session = await queue_request.get(WriteSession)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)

    async with session.begin():
        await inbox.add(
            replace(quarantined_member, user_id="99"),
            subscription=InboxSubscription.COMMAND,
        )

    async with consumer_app() as request:
        handler = await request.get(CollectorConsumer)

        with pytest.raises(QuarantinePendingException):
            await handler.consume(
                records.decode(collector_record), generation=assigned_generation
            )

    async with session.begin():
        saved = await quarantine.find(collector_record)
        assert saved is not None
        assert saved.status is QuarantineStatus.MANUAL
        assert saved.error_code == "InboxMessageConflictException"

        barrier = (await session.scalars(select(InboxProcessingBarrierModel))).one()
        assert barrier.scope is BarrierScope.GUILD
        assert not barrier.awaiting_route
        assert barrier.scope_key == quarantined_member.guild_id
        assert barrier.first_blocked_position == quarantined_member.stream_position
        assert barrier.command_delivery_id is None


async def test_admitted_redelivery_requires_every_inbox_subscription(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    collector_record: KafkaRecord,
    assigned_generation: int,
) -> None:
    records = await consumer_app.get(KafkaRecordCodec)
    session = await queue_request.get(WriteSession)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)

    async with consumer_app() as request:
        handler = await request.get(CollectorConsumer)

        with (
            patch.object(
                AsyncSchemaRegistryClient,
                "get_schema",
                side_effect=SchemaRegistryError(404, 40403, "missing"),
            ),
            pytest.raises(QuarantinePendingException),
        ):
            await handler.consume(
                records.decode(collector_record), generation=assigned_generation
            )

        async with session.begin():
            entry = await quarantine.find(collector_record)
            assert entry is not None

            await inbox.add(quarantined_member, subscription=InboxSubscription.COMMAND)
            await quarantine.admit(entry, event=quarantined_member)
            barrier = (await session.scalars(select(InboxProcessingBarrierModel))).one()
            assert barrier.scope is BarrierScope.GUILD
            assert not barrier.awaiting_route
            assert barrier.command_delivery_id is not None

        await handler.consume(
            records.decode(collector_record), generation=assigned_generation
        )

        async with session.begin():
            await session.execute(
                delete(InboxDeliveryModel).where(
                    InboxDeliveryModel.subscription == InboxSubscription.EVIDENCE
                )
            )

        with pytest.raises(QuarantineAdmissionException):
            await handler.consume(
                records.decode(collector_record), generation=assigned_generation
            )

    async with session.begin():
        assert (
            await session.scalars(select(InboxDeliveryModel.subscription))
        ).all() == [InboxSubscription.COMMAND]


async def test_verified_generation_does_not_authorize_another_partition(
    consumer_app: AsyncContainer,
    collector_record: KafkaRecord,
    assigned_generation: int,
) -> None:
    records = await consumer_app.get(KafkaRecordCodec)
    other = replace(collector_record, partition=collector_record.partition + 1)

    async with consumer_app() as request:
        handler = await request.get(CollectorConsumer)

        with pytest.raises(KafkaTopologyMismatchException):
            await handler.consume(records.decode(other), generation=assigned_generation)


@pytest.mark.parametrize(
    "missing", [InboxSubscription.COMMAND, InboxSubscription.EVIDENCE]
)
async def test_duplicate_with_a_lost_subscription_requires_manual_reconciliation(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    collector_record: KafkaRecord,
    assigned_generation: int,
    missing: InboxSubscription,
) -> None:
    records = await consumer_app.get(KafkaRecordCodec)
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)

    async with session.begin():
        await inbox.add(quarantined_member, subscription=InboxSubscription.COMMAND)
        await session.execute(
            delete(InboxDeliveryModel).where(InboxDeliveryModel.subscription == missing)
        )

    async with consumer_app() as request:
        handler = await request.get(CollectorConsumer)

        with pytest.raises(QuarantinePendingException):
            await handler.consume(
                records.decode(collector_record), generation=assigned_generation
            )

    async with session.begin():
        saved = await quarantine.find(collector_record)
        assert saved is not None
        assert saved.status is QuarantineStatus.MANUAL
        assert saved.error_code == "QuarantineAdmissionException"
        assert (
            await session.scalar(select(InboxProcessingBarrierModel.scope))
            is BarrierScope.GUILD
        )

        remaining = (
            await session.scalars(select(InboxDeliveryModel.subscription))
        ).one()
        assert remaining != missing
