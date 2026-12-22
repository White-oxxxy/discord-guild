from unittest.mock import patch

import pytest
from asyncpg import Connection, ConnectionDoesNotExistError
from dishka import AsyncContainer
from sqlalchemy import delete, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.member_evidence import MemberJoinTimeObservedDomainEvent
from src.infra.adapters.event_store.notifications import ReviewNotifications
from src.infra.adapters.event_store.reevaluation import MemberReevaluationQueue
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.member_reassessment import MemberReevaluationJobModel
from tests.fixtures.member_reassessment import prepare_reassessment


async def test_only_new_jobs_notify_after_outer_commit(
    queue_request: AsyncContainer,
    ready_confirmation: MemberJoinTimeObservedDomainEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    queue = await queue_request.get(MemberReevaluationQueue)
    notifications = ReviewNotifications()
    notifications.attach(session)
    ready = notifications.ready["reevaluation"]

    async with session.begin():
        await queue.enqueue([ready_confirmation])
        await session.execute(delete(MemberReevaluationJobModel))

    assert not ready.is_set()

    async with session.begin():
        async with session.begin_nested():
            async with session.begin_nested():
                await queue.enqueue([ready_confirmation])

            assert not ready.is_set()

        assert not ready.is_set()

    assert ready.is_set()
    ready.clear()

    await queue.enqueue([ready_confirmation])
    await session.commit()

    assert not ready.is_set()
    assert not notifications.ready["reassessment"].is_set()


async def test_store_notifies_only_matching_queue(
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    notifications = ReviewNotifications()
    notifications.attach(session)

    await prepare_reassessment(queue_request, "11")

    assert notifications.ready["reassessment"].is_set()
    assert not notifications.ready["reevaluation"].is_set()


@pytest.mark.parametrize("nested", [False, True])
async def test_rollback_discards_notifications(
    queue_request: AsyncContainer,
    ready_confirmation: MemberJoinTimeObservedDomainEvent,
    nested: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    queue = await queue_request.get(MemberReevaluationQueue)
    notifications = ReviewNotifications()
    notifications.attach(session)

    async with session.begin():
        await session.execute(delete(MemberReevaluationJobModel))

    async with session.begin() as outer:
        inner = await session.begin_nested()
        await queue.enqueue([ready_confirmation])

        if nested:
            await inner.rollback()
        else:
            await inner.commit()
            await outer.rollback()

    await session.commit()

    assert not notifications.ready["reevaluation"].is_set()


@pytest.mark.parametrize("insert_again", [False, True])
async def test_retry_uses_only_successful_attempt(
    queue_request: AsyncContainer,
    ready_confirmation: MemberJoinTimeObservedDomainEvent,
    insert_again: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    queue = await queue_request.get(MemberReevaluationQueue)
    notifications = ReviewNotifications()
    notifications.attach(session)
    ready = notifications.ready["reevaluation"]
    attempts = 0

    async with session.begin():
        await session.execute(delete(MemberReevaluationJobModel))

    async def write() -> None:
        nonlocal attempts
        attempts += 1

        async with session.begin():
            assert not ready.is_set()

            if attempts == 1 or insert_again:
                await queue.enqueue([ready_confirmation])

            if attempts == 1:
                await session.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )

    await TransactionRetry().run(write)

    assert attempts == 2
    assert ready.is_set() is insert_again


async def test_lost_commit_response_leaves_job_for_scheduler(
    queue_request: AsyncContainer,
    ready_confirmation: MemberJoinTimeObservedDomainEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    queue = await queue_request.get(MemberReevaluationQueue)
    notifications = ReviewNotifications()
    notifications.attach(session)
    execute = Connection.execute

    async def lose_response(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        result = await execute(connection, query, *args, timeout=timeout)

        if query == "COMMIT;":
            connection.terminate()
            raise ConnectionDoesNotExistError(
                "connection was closed in the middle of operation"
            )

        return result

    async with session.begin():
        await session.execute(delete(MemberReevaluationJobModel))

    with patch.object(Connection, "execute", lose_response), pytest.raises(DBAPIError):
        async with session.begin():
            await queue.enqueue([ready_confirmation])

    async with session.begin():
        jobs = await session.scalars(
            select(MemberReevaluationJobModel.trigger_event_id)
        )
        assert list(jobs) == [ready_confirmation.id]

    assert not notifications.ready["reevaluation"].is_set()
