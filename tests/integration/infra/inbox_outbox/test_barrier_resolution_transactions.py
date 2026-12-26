import asyncio
from dataclasses import replace
from unittest.mock import AsyncMock, patch
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import QueuePool

from src.infra.adapters.inbox_outbox.adapters.barrier_resolution import (
    SQLAlchemyBarrierResolutionAdapter,
)
from src.infra.adapters.inbox_outbox.exception.review import (
    BarrierResolutionConflictException,
    BarrierReviewDeniedException,
)
from src.infra.adapters.inbox_outbox.ports.review import (
    BarrierReviewReader,
)
from src.infra.adapters.inbox_outbox.review.inspector import BarrierInspector
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierResolutionOutcome,
    BarrierReview,
    ConfirmBarrierReview,
)
from src.infra.db.models.directory import (
    DirectoryProgressModel,
)
from src.infra.db.models.quarantine import (
    InboxBarrierResolutionModel,
    InboxProcessingBarrierModel,
)
from src.infra.db.session import WriteSession
from tests.factories.barrier_review import confirm_review, review_access


@pytest.mark.parametrize("same_request", [True, False])
async def test_concurrent_confirmations_write_one_audit_entry(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    snapshot_confirmation: ConfirmBarrierReview,
    same_request: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    revision = select(DirectoryProgressModel.barrier_revision)

    async with session.begin():
        initial = await session.scalar(revision)
        assert initial is not None

    other = (
        snapshot_confirmation
        if same_request
        else confirm_review(snapshot_confirmation.expected)
    )
    outcomes = await asyncio.gather(
        trusted_resolution.confirm(snapshot_confirmation),
        trusted_resolution.confirm(other),
        return_exceptions=True,
    )

    assert outcomes.count(BarrierResolutionOutcome.RELEASED) == 1

    if same_request:
        assert outcomes.count(BarrierResolutionOutcome.ALREADY_RELEASED) == 1
    else:
        assert (
            sum(
                isinstance(outcome, BarrierResolutionConflictException)
                for outcome in outcomes
            )
            == 1
        )

    async with session.begin():
        assert await session.scalar(revision) == initial + 1
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        audit = (await session.scalars(select(InboxBarrierResolutionModel))).one()
        assert audit.request_id in (snapshot_confirmation.request_id, other.request_id)


@pytest.mark.parametrize(
    ("sqlstate", "access"),
    [
        ("40001", "granted"),
        ("40001", "revoked"),
        ("40001", "switched"),
        ("40003", "granted"),
    ],
)
async def test_failure_after_delete_rolls_back_both_changes_and_rechecks_access(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    review_authorizer: AsyncMock,
    snapshot_confirmation: ConfirmBarrierReview,
    sqlstate: str,
    access: str,
) -> None:
    session = await queue_request.get(WriteSession)
    reader = await queue_request.get(BarrierReviewReader)
    release = SQLAlchemyBarrierResolutionAdapter._release
    attempts = 0

    async def interrupted(writer: WriteSession, expected: BarrierReview) -> None:
        nonlocal attempts
        attempts += 1
        await release(writer, expected)

        if attempts == 1:
            if access == "revoked":
                review_authorizer.authorize.side_effect = None
                review_authorizer.authorize.return_value = None

            elif access == "switched":
                review_authorizer.authorize.side_effect = None
                review_authorizer.authorize.return_value = review_access(
                    snapshot_confirmation
                )

            await writer.execute(
                text("SELECT crdb_internal.force_error(:state, 'interrupted')"),
                {"state": sqlstate},
            )

    with patch.object(
        SQLAlchemyBarrierResolutionAdapter, "_release", side_effect=interrupted
    ):
        if access != "granted":
            with pytest.raises(BarrierReviewDeniedException):
                await trusted_resolution.confirm(snapshot_confirmation)

        elif sqlstate == "40003":
            with pytest.raises(DBAPIError):
                await trusted_resolution.confirm(snapshot_confirmation)

        else:
            assert (
                await trusted_resolution.confirm(snapshot_confirmation)
                is BarrierResolutionOutcome.RELEASED
            )

    assert review_authorizer.authorize.await_count == (2 if sqlstate == "40001" else 1)
    expected = snapshot_confirmation.expected

    if access != "granted" or sqlstate == "40003":
        assert attempts == 1
        assert await reader.get(expected.barrier_id) == expected

        async with session.begin():
            assert (
                await session.scalar(select(InboxBarrierResolutionModel.request_id))
                is None
            )

    else:
        assert attempts == 2
        assert await reader.get(expected.barrier_id) is None

        async with session.begin():
            assert (
                await session.scalar(select(InboxBarrierResolutionModel.request_id))
                == snapshot_confirmation.request_id
            )


async def test_checkpoint_decision_has_its_own_serializable_transaction(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    duplicate_checkpoint_barrier: UUID,
    migration_engine: AsyncEngine,
) -> None:
    reader = await queue_request.get(BarrierReviewReader)
    review = await reader.get(duplicate_checkpoint_barrier)
    assert review is not None
    confirmation = confirm_review(review)
    engine = migration_engine.execution_options(isolation_level="READ COMMITTED")
    sessions = async_sessionmaker(engine, class_=WriteSession)
    resolution = replace(trusted_resolution, _sessions=sessions)
    inspector = await queue_request.get(BarrierInspector)
    inspect = inspector.inspect

    async def verify_session(
        session: AsyncSession, barrier_id: UUID
    ) -> BarrierReview | None:
        assert isinstance(session, WriteSession)
        assert await session.scalar(text("SHOW transaction_read_only")) == "off"
        assert (
            await session.scalar(text("SHOW transaction_isolation")) == "serializable"
        )

        return await inspect(session, barrier_id)

    async with sessions.begin() as caller:
        assert (
            await caller.scalar(text("SHOW transaction_isolation")) == "read committed"
        )

        with patch.object(BarrierInspector, "inspect", side_effect=verify_session):
            assert (
                await resolution.confirm(confirmation)
                is BarrierResolutionOutcome.RELEASED
            )

        assert (
            await caller.scalar(text("SHOW transaction_isolation")) == "read committed"
        )


async def test_concurrent_checkpoint_decisions_converge_without_a_guild_lock(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    duplicate_checkpoint_barrier: UUID,
) -> None:
    session = await queue_request.get(WriteSession)
    reader = await queue_request.get(BarrierReviewReader)
    review = await reader.get(duplicate_checkpoint_barrier)
    assert review is not None
    request = confirm_review(review)

    outcomes = await asyncio.gather(
        trusted_resolution.confirm(request), trusted_resolution.confirm(request)
    )

    assert set(outcomes) == {
        BarrierResolutionOutcome.RELEASED,
        BarrierResolutionOutcome.ALREADY_RELEASED,
    }

    async with session.begin():
        assert await session.scalar(select(DirectoryProgressModel.guild_id)) is None
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert (
            await session.scalars(select(InboxBarrierResolutionModel.request_id))
        ).one() == request.request_id


async def test_expiry_before_commit_rolls_back_audit_release_and_progress(
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    review_authorizer: AsyncMock,
    review_operator_id: UUID,
    snapshot_confirmation: ConfirmBarrierReview,
) -> None:
    session = await queue_request.get(WriteSession)
    reader = await queue_request.get(BarrierReviewReader)
    revision = select(DirectoryProgressModel.barrier_revision)
    access = review_access(snapshot_confirmation, operator_id=review_operator_id)
    review_authorizer.authorize.side_effect = None
    review_authorizer.authorize.return_value = access

    async with session.begin():
        initial = await session.scalar(revision)
        assert initial is not None

    with (
        patch(
            "src.infra.adapters.inbox_outbox.review.authorization._now",
            side_effect=(access.grant.valid_from, access.grant.expires_at),
        ) as clock,
        pytest.raises(BarrierReviewDeniedException),
    ):
        await trusted_resolution.confirm(snapshot_confirmation)

    assert clock.call_count == 2
    expected = snapshot_confirmation.expected
    assert await reader.get(expected.barrier_id) == expected

    async with session.begin():
        assert await session.scalar(revision) == initial
        assert (
            await session.scalar(select(InboxBarrierResolutionModel.request_id)) is None
        )


async def test_lost_reply_after_commit_requires_fresh_access_to_replay(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    trusted_resolution: SQLAlchemyBarrierResolutionAdapter,
    review_authorizer: AsyncMock,
    review_operator_id: UUID,
    snapshot_confirmation: ConfirmBarrierReview,
) -> None:
    session = await queue_request.get(WriteSession)
    revision = select(DirectoryProgressModel.barrier_revision)
    sessions = sessionmaker()
    pool = migration_engine.pool
    assert isinstance(pool, QueuePool)

    @event.listens_for(sessions, "after_commit", once=True)
    def lose_reply(_session: Session) -> None:
        raise ConnectionResetError

    interrupted = replace(
        trusted_resolution,
        _sessions=async_sessionmaker(
            migration_engine, class_=WriteSession, sync_session_class=sessions
        ),
    )

    async with session.begin():
        initial = await session.scalar(revision)
        assert initial is not None

    busy = pool.checkedout()

    with pytest.raises(ConnectionResetError):
        await interrupted.confirm(snapshot_confirmation)

    assert pool.checkedout() == busy
    review_authorizer.authorize.side_effect = None
    review_authorizer.authorize.return_value = None

    with pytest.raises(BarrierReviewDeniedException):
        await trusted_resolution.confirm(snapshot_confirmation)

    access = review_access(snapshot_confirmation, operator_id=review_operator_id)
    review_authorizer.authorize.return_value = access

    with (
        patch(
            "src.infra.adapters.inbox_outbox.review.authorization._now",
            side_effect=(access.grant.valid_from, access.grant.expires_at),
        ),
        pytest.raises(BarrierReviewDeniedException),
    ):
        await trusted_resolution.confirm(snapshot_confirmation)

    review_authorizer.authorize.return_value = review_access(
        snapshot_confirmation, operator_id=review_operator_id
    )
    assert (
        await trusted_resolution.confirm(snapshot_confirmation)
        is BarrierResolutionOutcome.ALREADY_RELEASED
    )
    assert review_authorizer.authorize.await_count == 4

    async with session.begin():
        assert await session.scalar(revision) == initial + 1
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        audit = (await session.scalars(select(InboxBarrierResolutionModel))).one()
        assert audit.request_id == snapshot_confirmation.request_id
        assert audit.operator_id == review_operator_id
