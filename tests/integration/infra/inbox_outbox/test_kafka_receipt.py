from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, update

from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    InvalidKafkaCheckpointException,
    StaleKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageConflictException,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantineAdmissionException,
    QuarantineConflictException,
    QuarantinePendingException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.receipt import KafkaInboxWriter
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    ProcessingBarrier,
    QuarantineStatus,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import kafka_record


async def test_receipt_replay_and_duplicate_at_a_new_offset_preserve_deliveries(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
    quarantined_member: GuildMemberObservedIntegrationEvent,
) -> None:
    writer = await queue_request.get(KafkaInboxWriter)
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    record = kafka_record()

    accepted = await writer.write(
        record, quarantined_member, expected=acquired_checkpoint
    )
    assert accepted == replace(acquired_checkpoint, next_offset=1)

    row = InboxDeliveryModel
    deliveries = select(row.id, row.subscription, row.status).order_by(row.id)

    async with session.begin():
        await session.execute(update(row).values(status=MessageStatus.PROCESSED))
        original = (await session.execute(deliveries)).all()
        assert {item.subscription for item in original} == {
            InboxSubscription.COMMAND,
            InboxSubscription.EVIDENCE,
        }

    assert await writer.write(record, quarantined_member, expected=accepted) == accepted

    duplicate = await writer.write(
        replace(record, offset=1), quarantined_member, expected=accepted
    )
    assert duplicate == replace(accepted, next_offset=2)

    async with session.begin():
        assert (await session.execute(deliveries)).all() == original
        assert await store.read(duplicate.source) == duplicate

        await session.execute(delete(row))
        await session.execute(delete(InboxMessageModel))

    with pytest.raises(QuarantineAdmissionException):
        await writer.write(record, quarantined_member, expected=duplicate)

    async with session.begin():
        assert await store.read(duplicate.source) == duplicate
        assert await session.scalar(select(row.id)) is None
        assert await session.scalar(select(InboxMessageModel.event_id)) is None


@pytest.mark.parametrize(
    "missing", [InboxSubscription.COMMAND, InboxSubscription.EVIDENCE, None]
)
async def test_duplicate_cannot_recreate_missing_deliveries(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    missing: InboxSubscription | None,
) -> None:
    writer = await queue_request.get(KafkaInboxWriter)
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    accepted = await writer.write(
        kafka_record(), quarantined_member, expected=acquired_checkpoint
    )

    row = InboxDeliveryModel
    remove = delete(row)

    if missing is not None:
        remove = remove.where(row.subscription == missing)

    async with session.begin():
        await session.execute(remove)
        remaining = list(await session.scalars(select(row.id)))
        assert len(remaining) == int(missing is not None)

    with pytest.raises(QuarantineAdmissionException):
        await writer.write(
            replace(kafka_record(), offset=1), quarantined_member, expected=accepted
        )

    async with session.begin():
        assert await store.read(accepted.source) == accepted
        assert list(await session.scalars(select(row.id))) == remaining


async def test_conflict_unverified_gap_and_unknown_replay_cannot_advance(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
    quarantined_member: GuildMemberObservedIntegrationEvent,
) -> None:
    writer = await queue_request.get(KafkaInboxWriter)
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    record = kafka_record()
    accepted = await writer.write(
        record, quarantined_member, expected=acquired_checkpoint
    )

    with pytest.raises(InboxMessageConflictException):
        await writer.write(
            replace(record, offset=1),
            replace(quarantined_member, user_id="99"),
            expected=accepted,
        )

    other = replace(quarantined_member, event_id=uuid4())

    with pytest.raises(QuarantineAdmissionException):
        await writer.write(record, other, expected=accepted)

    with pytest.raises(InvalidKafkaCheckpointException):
        await writer.write(replace(record, offset=2), other, expected=accepted)

    async with session.begin():
        assert await store.read(accepted.source) == accepted
        assert list(await session.scalars(select(InboxMessageModel.event_id))) == [
            quarantined_member.event_id
        ]


@pytest.mark.parametrize("waiting", [False, True])
async def test_quarantine_requires_verified_admission_before_progress(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    waiting: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    writer = await queue_request.get(KafkaInboxWriter)
    store = await queue_request.get(KafkaCheckpointStore)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)
    record = kafka_record()

    async with session.begin():
        entry = await quarantine.register(
            record,
            error_code="schema",
            barriers=(ProcessingBarrier(scope=BarrierScope.PARTITION),),
            retry_after=timedelta(seconds=30) if waiting else None,
        )
        assert entry.status is (
            QuarantineStatus.WAITING if waiting else QuarantineStatus.MANUAL
        )

    with pytest.raises(QuarantinePendingException):
        await writer.write(record, quarantined_member, expected=acquired_checkpoint)

    async with session.begin():
        assert await session.scalar(select(InboxMessageModel.event_id)) is None
        await inbox.add(quarantined_member, subscription=InboxSubscription.COMMAND)
        await quarantine.admit(entry, event=quarantined_member)

    with pytest.raises(QuarantineConflictException):
        await writer.write(
            replace(record, payload=b"changed"),
            quarantined_member,
            expected=acquired_checkpoint,
        )

    with pytest.raises(QuarantineAdmissionException):
        await writer.write(
            record,
            replace(quarantined_member, event_id=uuid4()),
            expected=acquired_checkpoint,
        )

    async with session.begin():
        assert await store.read(acquired_checkpoint.source) == acquired_checkpoint

    accepted = await writer.write(
        record, quarantined_member, expected=acquired_checkpoint
    )
    assert accepted == replace(acquired_checkpoint, next_offset=1)


async def test_previous_owner_cannot_confirm_replay_or_insert_a_new_event(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
    quarantined_member: GuildMemberObservedIntegrationEvent,
) -> None:
    writer = await queue_request.get(KafkaInboxWriter)
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    record = kafka_record()
    accepted = await writer.write(
        record, quarantined_member, expected=acquired_checkpoint
    )

    async with session.begin():
        successor = await store.acquire(accepted)

    with pytest.raises(StaleKafkaCheckpointException):
        await writer.write(record, quarantined_member, expected=accepted)

    with pytest.raises(StaleKafkaCheckpointException):
        await writer.write(
            replace(record, offset=1),
            replace(quarantined_member, event_id=uuid4()),
            expected=accepted,
        )

    async with session.begin():
        assert await store.read(accepted.source) == successor
        assert list(await session.scalars(select(InboxMessageModel.event_id))) == [
            quarantined_member.event_id
        ]
        assert list(await session.scalars(select(InboxDeliveryModel.event_id))) == [
            quarantined_member.event_id,
            quarantined_member.event_id,
        ]
