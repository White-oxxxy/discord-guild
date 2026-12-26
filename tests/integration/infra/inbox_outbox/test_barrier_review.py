import asyncio
from dataclasses import replace
from unittest.mock import Mock, patch
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, text, update
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.ports.review import BarrierReviewReader
from src.infra.adapters.inbox_outbox.processors.barriers import BarrierReconciler
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.inbox_outbox.review.inspector import BarrierInspector
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReview,
    BarrierReviewReason,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import ReadSession, WriteSession
from src.infra.projections.directory import directory_payload_digest
from tests.factories.quarantine_record import admit_observation, kafka_record


async def test_legacy_snapshot_review_is_read_only_without_loading_kafka_bytes(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    legacy_snapshot_barrier: UUID,
) -> None:
    reader = await queue_request.get(BarrierReviewReader)
    inspector = await queue_request.get(BarrierInspector)
    reconcile = await queue_request.get(BarrierReconciler)
    positions = await queue_request.get(DirectoryPositionReader)
    writer = await queue_request.get(WriteSession)
    trace = Mock()
    inspect = inspector.inspect

    async def verify_session(
        session: AsyncSession, barrier_id: UUID
    ) -> BarrierReview | None:
        assert isinstance(session, ReadSession)
        assert await session.scalar(text("SHOW transaction_read_only")) == "on"
        assert (
            await session.scalar(text("SHOW transaction_isolation")) == "serializable"
        )

        return await inspect(session, barrier_id)

    sqlalchemy_event.listen(
        migration_engine.sync_engine, "before_cursor_execute", trace
    )
    try:
        with patch.object(BarrierInspector, "inspect", side_effect=verify_session):
            review = await reader.get(legacy_snapshot_barrier)
    finally:
        sqlalchemy_event.remove(
            migration_engine.sync_engine, "before_cursor_execute", trace
        )

    assert review is not None
    assert review.reason is BarrierReviewReason.LEGACY_SNAPSHOT
    assert review.guild_id == "11" and review.stream_position == 2
    assert review.command_id and review.processed_at
    assert review.message_sha256 and review.message_sha256 not in repr(review)
    assert review.original_command_id and review.original_event_id and review.fact_id
    assert "Moderators" not in repr(review)
    assert "kafka_quarantine.payload" not in str(trace.call_args_list)
    assert "kafka_quarantine.headers" not in str(trace.call_args_list)
    assert "kafka_quarantine.key" not in str(trace.call_args_list)
    assert not writer.in_transaction()

    await reconcile.process_page(cursor=None, size=1, stop=asyncio.Event())

    assert await reader.get(legacy_snapshot_barrier) == review
    assert await reader.get(uuid4()) is None

    async with writer.begin():
        assert await positions.applied_position("11") == 2
        assert await positions.confirmed_position("11") is None


async def test_duplicate_checkpoint_points_to_the_original_observation(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    duplicate_checkpoint_barrier: UUID,
) -> None:
    reader = await queue_request.get(BarrierReviewReader)
    review = await reader.get(duplicate_checkpoint_barrier)

    assert review is not None
    assert review.reason is BarrierReviewReason.DUPLICATE_CHECKPOINT
    assert review.original_event_id == coverage_changed.event_id
    assert (
        review.original_command_id and review.original_command_id != review.command_id
    )
    assert review.fact_id and review.message_sha256
    assert review.event_id != review.original_event_id
    assert review.guild_id == coverage_changed.guild_id
    assert review.stream_position == coverage_changed.stream_position
    assert review.scope is BarrierScope.PARTITION


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("receipt", BarrierReviewReason.MISSING_RECEIPT),
        ("digest", BarrierReviewReason.MISSING_DIGEST),
        ("payload", BarrierReviewReason.CONFLICT),
        ("delivery", BarrierReviewReason.CONFLICT),
        ("entity", BarrierReviewReason.CONFLICT),
        ("missing_original", BarrierReviewReason.MISSING_HISTORY),
        ("unknown", BarrierReviewReason.UNKNOWN_POSITION),
        ("command", BarrierReviewReason.MISSING_COMMAND),
        ("progress", BarrierReviewReason.POSITION_GAP),
        ("schema", BarrierReviewReason.UNREADABLE),
    ],
)
async def test_damaged_snapshot_is_not_classified_as_an_unchanged_snapshot(
    queue_request: AsyncContainer,
    legacy_snapshot_barrier: UUID,
    change: str,
    expected: BarrierReviewReason,
) -> None:
    reader = await queue_request.get(BarrierReviewReader)
    session = await queue_request.get(WriteSession)
    receipt = DirectoryObservationModel

    async with session.begin():
        match change:
            case "receipt":
                await session.execute(delete(receipt))

            case "digest":
                await session.execute(update(receipt).values(payload_sha256=None))

            case "payload":
                await session.execute(update(receipt).values(payload_sha256="0" * 64))

            case "entity":
                await session.execute(update(receipt).values(entity_id="99"))

            case "missing_original":
                await session.execute(
                    delete(receipt).where(receipt.stream_position == 1)
                )

            case "unknown":
                await session.execute(
                    update(InboxProcessingBarrierModel).values(
                        first_blocked_position=None
                    )
                )

            case "delivery":
                await session.execute(
                    update(receipt).values(command_delivery_id=uuid4())
                )

            case "command":
                await session.execute(delete(InboxDeliveryModel))

            case "progress":
                await session.execute(
                    update(DirectoryProgressModel).values(applied_position=1)
                )

            case "schema":
                await session.execute(
                    update(InboxMessageModel).values(event_version=99)
                )

    review = await reader.get(legacy_snapshot_barrier)
    assert review is not None and review.reason is expected


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("missing", BarrierReviewReason.MISSING_HISTORY),
        ("different", BarrierReviewReason.CONFLICT),
        ("original", BarrierReviewReason.CONFLICT),
        ("boolean", BarrierReviewReason.CONFLICT),
        ("time", BarrierReviewReason.CONFLICT),
        ("schema", BarrierReviewReason.UNREADABLE),
        ("explicit", BarrierReviewReason.EXPLICIT_HOLD),
    ],
)
async def test_checkpoint_review_rejects_mismatched_history(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    duplicate_checkpoint_barrier: UUID,
    change: str,
    expected: BarrierReviewReason,
) -> None:
    reader = await queue_request.get(BarrierReviewReader)
    session = await queue_request.get(WriteSession)
    delivery = InboxDeliveryModel
    original = delivery.event_id == coverage_changed.event_id

    async with session.begin():
        match change:
            case "missing":
                await session.execute(delete(delivery).where(original))

            case "different":
                message = InboxMessageModel
                duplicate = (
                    await session.scalars(
                        select(message).where(
                            message.event_id != coverage_changed.event_id
                        )
                    )
                ).one()
                duplicate.payload = {**duplicate.payload, "stream_position": 10}

            case "original" | "boolean":
                initial = await session.get(
                    InboxMessageModel, coverage_changed.event_id
                )
                assert initial is not None
                altered = {
                    **initial.payload,
                    "stream_position": False if change == "boolean" else 10,
                }
                await session.execute(
                    update(InboxMessageModel)
                    .where(InboxMessageModel.event_id == coverage_changed.event_id)
                    .values(payload=altered)
                )

            case "time":
                await session.execute(
                    update(delivery)
                    .where(original)
                    .values(processed_at=coverage_changed.accurate_at)
                )

            case "schema":
                await session.execute(
                    update(DomainEventModel).values(schema_version=999)
                )

            case "explicit":
                await session.execute(
                    update(InboxProcessingBarrierModel).values(awaiting_route=False)
                )

    review = await reader.get(duplicate_checkpoint_barrier)
    assert review is not None and review.reason is expected


async def test_review_never_treats_an_unfinished_subscription_as_missing_history(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    reader = await queue_request.get(BarrierReviewReader)
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    event = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )

    async with session.begin():
        await inbox.add(event, subscription=InboxSubscription.COMMAND)
        await admit_observation(quarantine, event)
        barrier = (await session.scalars(select(InboxProcessingBarrierModel.id))).one()

    review = await reader.get(barrier)
    assert review and review.reason is BarrierReviewReason.INCOMPLETE_COMMAND
    assert await commands.process_next() is MessageStatus.PROCESSED

    review = await reader.get(barrier)
    assert review and review.reason is BarrierReviewReason.INCOMPLETE_EVIDENCE
    assert await evidence.process_next() is MessageStatus.PROCESSED

    review = await reader.get(barrier)
    assert review and review.reason is BarrierReviewReason.AUTOMATIC


async def test_changed_role_is_not_an_unchanged_snapshot_even_with_a_matching_receipt(
    queue_request: AsyncContainer,
    legacy_snapshot_barrier: UUID,
) -> None:
    session = await queue_request.get(WriteSession)
    reader = await queue_request.get(BarrierReviewReader)
    mapper = await queue_request.get(InboxEventMapper)
    review = await reader.get(legacy_snapshot_barrier)
    assert review and review.event_id

    async with session.begin():
        message = await session.get(InboxMessageModel, review.event_id)
        assert message is not None
        message.payload = {**message.payload, "name": "Changed"}
        assert review.command_id is not None
        command = await session.get(InboxDeliveryModel, review.command_id)
        assert command is not None
        event = mapper.to_event(InboxMessageModelConvertor.from_delivery(command))
        assert isinstance(event, GuildRoleObservedIntegrationEvent)
        assert event.name == "Changed"

        receipt = DirectoryObservationModel
        await session.execute(
            update(receipt)
            .where(receipt.event_id == review.event_id)
            .values(payload_sha256=directory_payload_digest(event))
        )

    changed = await reader.get(legacy_snapshot_barrier)

    assert changed and changed.reason is BarrierReviewReason.CONFLICT


async def test_unadmitted_record_is_not_an_admitted_conflict(
    queue_request: AsyncContainer,
) -> None:
    reader = await queue_request.get(BarrierReviewReader)
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)

    async with session.begin():
        await quarantine.register(
            kafka_record(),
            error_code="schema",
            barriers=(
                ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True),
            ),
        )
        barrier = (await session.scalars(select(InboxProcessingBarrierModel.id))).one()

    review = await reader.get(barrier)

    assert review is not None and review.reason is BarrierReviewReason.NOT_ADMITTED
    assert review.event_id is None
