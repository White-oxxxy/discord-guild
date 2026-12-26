from dataclasses import asdict, replace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncEngine

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.adapters.barrier_resolution import (
    SQLAlchemyBarrierResolutionAdapter,
)
from src.infra.adapters.inbox_outbox.exception.review import (
    BarrierResolutionConflictException,
    BarrierReviewAccessUnavailableException,
    BarrierReviewDeniedException,
    InvalidBarrierReviewException,
    StaleBarrierReviewException,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.ports.review import (
    BarrierResolution,
    BarrierReviewReader,
)
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierResolutionOutcome,
    BarrierReviewReason,
    ConfirmBarrierReview,
)
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.event_store import DomainEventModel, EventSequenceEntryModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.models.quarantine import (
    InboxBarrierResolutionModel,
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import WriteSession
from tests.factories.barrier_review import confirm_review, review_access
from tests.factories.quarantine_record import kafka_record
from tests.ioc.database import engine_provider


async def _unchanged_data(session: WriteSession) -> dict[str, list[object]]:
    state: dict[str, list[object]] = {}

    for model in (
        KafkaQuarantineModel,
        InboxMessageModel,
        InboxDeliveryModel,
        DirectoryObservationModel,
        DomainEventModel,
        EventSequenceEntryModel,
        OutboxMessageModel,
    ):
        table = model.__table__
        result = await session.execute(select(table).order_by(*table.primary_key))
        state[model.__tablename__] = list(result)

    return state


async def test_default_and_unavailable_authorizers_leave_the_barrier_intact(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    review_authorizer: AsyncMock,
    snapshot_confirmation: ConfirmBarrierReview,
    caplog: pytest.LogCaptureFixture,
) -> None:
    production = await queue_request.get(BarrierResolution)
    reader = await queue_request.get(BarrierReviewReader)
    session = await queue_request.get(WriteSession)
    expected = snapshot_confirmation.expected

    with pytest.raises(BarrierReviewDeniedException):
        await production.confirm(snapshot_confirmation)

    review_authorizer.authorize.side_effect = None

    for principal in (None, UUID(int=0), uuid4(), "administrator"):
        review_authorizer.authorize.return_value = principal

        with pytest.raises(BarrierReviewDeniedException):
            await trusted_resolution.confirm(snapshot_confirmation)

    review_authorizer.authorize.side_effect = TimeoutError(
        "private authorization details"
    )

    with pytest.raises(BarrierReviewAccessUnavailableException) as error:
        await trusted_resolution.confirm(snapshot_confirmation)

    assert "private authorization details" not in str(error.value)
    assert "private authorization details" not in caplog.text
    failures = [
        record
        for record in caplog.records
        if record.getMessage() == "Inbox barrier authorization failed"
    ]
    assert len(failures) == 6
    assert all(record.exc_info is None for record in failures)
    assert all(
        record.__dict__["request_id"] == snapshot_confirmation.request_id
        for record in failures
    )
    assert all(
        record.__dict__["quarantine_id"] == expected.quarantine_id
        for record in failures
    )
    assert failures[0].__dict__["error_type"] == BarrierReviewDeniedException.__name__
    assert (
        failures[-1].__dict__["error_type"]
        == BarrierReviewAccessUnavailableException.__name__
    )

    assert await reader.get(expected.barrier_id) == expected

    async with session.begin():
        assert (
            await session.scalar(select(InboxBarrierResolutionModel.request_id)) is None
        )


async def test_confirmation_records_one_decision_and_replays_after_restart(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    review_authorizer: AsyncMock,
    review_operator_id: UUID,
    snapshot_confirmation: ConfirmBarrierReview,
) -> None:
    session = await queue_request.get(WriteSession)
    positions = await queue_request.get(DirectoryPositionReader)
    reader = await queue_request.get(BarrierReviewReader)
    expected = snapshot_confirmation.expected
    revision = select(DirectoryProgressModel.barrier_revision)

    async with session.begin():
        before = await _unchanged_data(session)
        initial = await session.scalar(revision)
        assert initial is not None
        assert await positions.confirmed_position("11") is None

    assert (
        await trusted_resolution.confirm(snapshot_confirmation)
        is BarrierResolutionOutcome.RELEASED
    )
    review_authorizer.authorize.assert_awaited_once_with(snapshot_confirmation)
    assert await reader.get(expected.barrier_id) is None

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as scope,
    ):
        resolution = await scope.get(BarrierResolution)
        assert isinstance(resolution, SQLAlchemyBarrierResolutionAdapter)

        with pytest.raises(BarrierReviewDeniedException):
            await resolution.confirm(snapshot_confirmation)

        restarted = replace(resolution, _authorizer=review_authorizer)
        assert (
            await restarted.confirm(snapshot_confirmation)
            is BarrierResolutionOutcome.ALREADY_RELEASED
        )

    assert review_authorizer.authorize.await_count == 2

    async with session.begin():
        assert await session.scalar(revision) == initial + 1
        assert await positions.confirmed_position("11") == 2
        assert await _unchanged_data(session) == before

        audit = (await session.scalars(select(InboxBarrierResolutionModel))).one()
        assert audit.request_id == snapshot_confirmation.request_id
        assert audit.case_id == snapshot_confirmation.case_id
        assert audit.operator_id == review_operator_id
        assert audit.recorded_at and audit.recorded_at.tzinfo

        for name, value in asdict(expected).items():
            assert getattr(audit, name) == value


async def test_member_snapshot_keeps_its_evidence_delivery(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    legacy_member_barrier: UUID,
) -> None:
    session = await queue_request.get(WriteSession)
    reader = await queue_request.get(BarrierReviewReader)
    review = await reader.get(legacy_member_barrier)
    assert review is not None and review.reason is BarrierReviewReason.LEGACY_SNAPSHOT
    assert review.evidence_id is not None
    assert review.evidence_fact_id is not None

    async with session.begin():
        before = await _unchanged_data(session)

    assert (
        await trusted_resolution.confirm(confirm_review(review))
        is BarrierResolutionOutcome.RELEASED
    )

    async with session.begin():
        assert await _unchanged_data(session) == before
        assert (
            await session.scalar(select(InboxBarrierResolutionModel.evidence_id))
            == review.evidence_id
        )


async def test_review_only_releases_the_expected_partition_hold(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    duplicate_checkpoint_barrier: UUID,
) -> None:
    session = await queue_request.get(WriteSession)
    reader = await queue_request.get(BarrierReviewReader)
    quarantine = await queue_request.get(Quarantine)
    positions = await queue_request.get(DirectoryPositionReader)
    review = await reader.get(duplicate_checkpoint_barrier)
    assert (
        review is not None and review.reason is BarrierReviewReason.DUPLICATE_CHECKPOINT
    )

    async with session.begin():
        other = await quarantine.register(
            replace(kafka_record(), offset=1),
            error_code="schema",
            barriers=(ProcessingBarrier(scope=BarrierScope.PARTITION),),
        )
        before = await _unchanged_data(session)

    assert (
        await trusted_resolution.confirm(confirm_review(review))
        is BarrierResolutionOutcome.RELEASED
    )

    async with session.begin():
        assert await _unchanged_data(session) == before
        assert await positions.confirmed_position("11") is None
        assert await session.scalar(select(DirectoryProgressModel.guild_id)) is None
        assert (
            await session.scalar(select(InboxBarrierResolutionModel.fact_id))
            == review.fact_id
        )
        remaining = (await session.scalars(select(InboxProcessingBarrierModel))).one()
        assert remaining.quarantine_id == other.id
        assert not remaining.awaiting_route


@pytest.mark.parametrize(
    "change",
    [
        "version",
        "receipt",
        "lost_progress",
        "command",
        "fact",
        "barrier",
        "proof",
        "message",
        "automatic",
    ],
)
async def test_stale_review_cannot_release_a_changed_barrier(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    snapshot_confirmation: ConfirmBarrierReview,
    change: str,
) -> None:
    session = await queue_request.get(WriteSession)
    expected = snapshot_confirmation.expected
    receipt = DirectoryObservationModel
    audit = InboxBarrierResolutionModel
    barrier = InboxProcessingBarrierModel

    async with session.begin():
        match change:
            case "version":
                await session.execute(update(KafkaQuarantineModel).values(version=99))

            case "lost_progress":
                await session.execute(delete(DirectoryProgressModel))

            case "receipt":
                await session.execute(
                    update(receipt)
                    .where(receipt.event_id == expected.event_id)
                    .values(payload_sha256=None)
                )

            case "command":
                await session.execute(
                    update(InboxDeliveryModel)
                    .where(InboxDeliveryModel.id == expected.command_id)
                    .values(id=uuid4())
                )

            case "fact":
                await session.execute(update(DomainEventModel).values(event_id=uuid4()))

            case "barrier":
                await session.execute(update(barrier).values(id=uuid4()))

            case "proof":
                await session.execute(
                    delete(InboxDeliveryModel).where(
                        InboxDeliveryModel.id == expected.original_command_id
                    )
                )

            case "message":
                snapshot_confirmation = replace(
                    snapshot_confirmation,
                    expected=replace(expected, message_sha256="ab" * 32),
                )

            case "automatic":
                await session.execute(
                    update(receipt)
                    .where(receipt.event_id == expected.event_id)
                    .values(command_delivery_id=expected.command_id)
                )

        remaining = await session.scalar(select(barrier.id))
        before = await session.scalar(select(DirectoryProgressModel.barrier_revision))

    with pytest.raises(StaleBarrierReviewException):
        await trusted_resolution.confirm(snapshot_confirmation)

    async with session.begin():
        assert await session.scalar(select(barrier.id)) == remaining
        assert await session.scalar(select(audit.request_id)) is None
        assert (
            await session.scalar(select(DirectoryProgressModel.barrier_revision))
            == before
        )


async def test_no_decision_when_the_authority_or_review_details_change(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    review_authorizer: AsyncMock,
    snapshot_confirmation: ConfirmBarrierReview,
) -> None:
    session = await queue_request.get(WriteSession)
    expected = snapshot_confirmation.expected
    invalid = replace(expected, reason=BarrierReviewReason.MISSING_DIGEST)

    with pytest.raises(InvalidBarrierReviewException):
        await trusted_resolution.confirm(
            replace(snapshot_confirmation, expected=invalid)
        )

    review_authorizer.authorize.assert_not_awaited()
    assert (
        await trusted_resolution.confirm(snapshot_confirmation)
        is BarrierResolutionOutcome.RELEASED
    )

    for other in (
        replace(snapshot_confirmation, request_id=uuid4()),
        replace(snapshot_confirmation, case_id=uuid4()),
        replace(snapshot_confirmation, expected=replace(expected, barrier_id=uuid4())),
        replace(snapshot_confirmation, expected=replace(expected, fact_id=uuid4())),
    ):
        with pytest.raises(BarrierResolutionConflictException):
            await trusted_resolution.confirm(other)

    review_authorizer.authorize.side_effect = None
    review_authorizer.authorize.return_value = review_access(snapshot_confirmation)

    with pytest.raises(BarrierResolutionConflictException):
        await trusted_resolution.confirm(snapshot_confirmation)

    review_authorizer.authorize.return_value = None

    with pytest.raises(BarrierReviewDeniedException):
        await trusted_resolution.confirm(snapshot_confirmation)

    async with session.begin():
        audit = (await session.scalars(select(InboxBarrierResolutionModel))).one()
        assert audit.request_id == snapshot_confirmation.request_id


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("time", BarrierReviewReason.CONFLICT),
        ("missing", BarrierReviewReason.MISSING_HISTORY),
        ("schema", BarrierReviewReason.UNREADABLE),
        ("delivery", BarrierReviewReason.INCOMPLETE_EVIDENCE),
    ],
)
async def test_member_evidence_is_verified_again_before_commit(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    legacy_member_barrier: UUID,
    change: str,
    expected: BarrierReviewReason,
) -> None:
    session = await queue_request.get(WriteSession)
    reader = await queue_request.get(BarrierReviewReader)
    review = await reader.get(legacy_member_barrier)
    assert review and review.evidence_fact_id and review.evidence_id

    history = DomainEventModel
    fact = history.event_id == review.evidence_fact_id
    delivery = InboxDeliveryModel

    async with session.begin():
        match change:
            case "time":
                await session.execute(
                    update(history).where(fact).values(recorded_at=review.processed_at)
                )

            case "missing":
                await session.execute(
                    update(history).where(fact).values(observation_id=uuid4())
                )

            case "schema":
                await session.execute(
                    update(history).where(fact).values(schema_version=999)
                )

            case "delivery":
                await session.execute(
                    delete(delivery).where(delivery.id == review.evidence_id)
                )

    changed = await reader.get(legacy_member_barrier)
    assert changed and changed.reason is expected

    with pytest.raises(StaleBarrierReviewException):
        await trusted_resolution.confirm(confirm_review(review))

    async with session.begin():
        assert (
            await session.scalar(select(InboxBarrierResolutionModel.request_id)) is None
        )
        assert (
            await session.scalar(select(InboxProcessingBarrierModel.id))
            == legacy_member_barrier
        )


async def test_decision_does_not_clear_another_cause_for_the_same_guild_position(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    snapshot_confirmation: ConfirmBarrierReview,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    positions = await queue_request.get(DirectoryPositionReader)
    revision = select(DirectoryProgressModel.barrier_revision)
    expected = snapshot_confirmation.expected

    async with session.begin():
        other = await quarantine.register(
            replace(kafka_record(), offset=1),
            error_code="schema",
            barriers=(
                ProcessingBarrier(
                    scope=BarrierScope.GUILD,
                    guild_id=expected.guild_id,
                    first_blocked_position=expected.stream_position,
                ),
            ),
        )
        initial = await session.scalar(revision)
        assert initial is not None

    assert (
        await trusted_resolution.confirm(snapshot_confirmation)
        is BarrierResolutionOutcome.RELEASED
    )
    assert (
        await trusted_resolution.confirm(snapshot_confirmation)
        is BarrierResolutionOutcome.ALREADY_RELEASED
    )

    async with session.begin():
        assert await positions.applied_position("11") == 2
        assert await positions.confirmed_position("11") is None
        assert await session.scalar(revision) == initial + 1
        remaining = (await session.scalars(select(InboxProcessingBarrierModel))).one()
        assert remaining.quarantine_id == other.id
        assert remaining.scope is BarrierScope.GUILD
