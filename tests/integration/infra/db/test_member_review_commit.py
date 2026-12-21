import asyncio
from unittest.mock import patch
from uuid import UUID

import pytest
from asyncpg import Connection, ConnectionDoesNotExistError
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.command.member.review.exception import (
    ManualMemberReviewRequiredException,
)
from src.bootstrap.ioc.container import create_container
from src.domain.event_store.base import EventStore
from src.infra.adapters.event_store.metrics import ReviewMetrics
from src.infra.adapters.event_store.processor import (
    MemberReassessmentProcessor,
    MemberReevaluationProcessor,
)
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.outbox import OutboxMessageModel
from tests.fixtures.member_reassessment import MEMBER, process_ready_job
from tests.ioc.database import engine_provider


@pytest.mark.parametrize("committed", [False, True])
@pytest.mark.usefixtures("reassessment")
async def test_reassessment_commit_disconnect(
    queue_request: AsyncContainer, committed: bool
) -> None:
    processor = await queue_request.get(MemberReassessmentProcessor)
    await check_disconnect(queue_request, processor, committed)


@pytest.mark.parametrize("committed", [False, True])
@pytest.mark.usefixtures("ready_confirmation")
async def test_reevaluation_commit_disconnect(
    queue_request: AsyncContainer, committed: bool
) -> None:
    processor = await queue_request.get(MemberReevaluationProcessor)
    await check_disconnect(queue_request, processor, committed)


async def check_disconnect(
    request: AsyncContainer,
    processor: MemberReassessmentProcessor | MemberReevaluationProcessor,
    committed: bool,
) -> None:
    session = await request.get(AsyncSession)
    model = (
        MemberReassessmentJobModel
        if isinstance(processor, MemberReassessmentProcessor)
        else MemberReevaluationJobModel
    )
    async with session.begin():
        events = set(await session.scalars(select(DomainEventModel.event_id)))
        messages = set(await session.scalars(select(OutboxMessageModel.event_id)))

    status = await interrupt_commit(processor, committed=committed)

    async with session.begin():
        job = (
            await session.scalars(
                select(model)
                .where(model.attempts == 1)
                .execution_options(populate_existing=True)
            )
        ).one()
        current = set(await session.scalars(select(DomainEventModel.event_id)))
        published = set(await session.scalars(select(OutboxMessageModel.event_id)))

        if committed:
            assert job.status is ReassessmentJobStatus.COMPLETED
            assert job.last_error_code is None
            assert events < current
            assert len(published - messages) == 1
            assert status is ReassessmentJobStatus.COMPLETED
        else:
            assert status is job.status is ReassessmentJobStatus.PENDING
            assert job.last_error_code is not None
            assert current == events
            assert published == messages
            job.next_attempt_at = job.created_at

    if not committed:
        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED

    if isinstance(processor, MemberReevaluationProcessor):
        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED

    assert await processor.process_next() is None

    async with session.begin():
        jobs = list(
            await session.scalars(
                select(model).execution_options(populate_existing=True)
            )
        )
        assert all(item.status is ReassessmentJobStatus.COMPLETED for item in jobs)
        assert sum(item.attempts for item in jobs) == len(jobs) + int(not committed)
        final = set(await session.scalars(select(OutboxMessageModel.event_id)))
        assert len(final - messages) == 1


@pytest.mark.usefixtures("reassessment")
async def test_manual_review_survives_lost_commit_response(
    queue_request: AsyncContainer,
) -> None:
    processor = await queue_request.get(MemberReassessmentProcessor)
    session = await queue_request.get(AsyncSession)

    status = await interrupt_commit(processor, committed=True, manual=True)
    assert status is ReassessmentJobStatus.MANUAL
    assert await processor.process_next() is None

    async with session.begin():
        job = (await session.scalars(select(MemberReassessmentJobModel))).one()
        assert job.status is ReassessmentJobStatus.MANUAL
        assert job.attempts == 1
        assert job.last_error_code == "ManualMemberReviewRequiredException"


async def interrupt_commit(
    processor: MemberReassessmentProcessor | MemberReevaluationProcessor,
    *,
    committed: bool,
    manual: bool = False,
    resolution_committed: bool | None = None,
) -> ReassessmentJobStatus | None:
    execute = Connection.execute
    commits = [committed]

    if resolution_committed is not None:
        commits.append(resolution_committed)

    async def interrupt(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        if query != "COMMIT;" or not commits or not handle.await_count:
            return await execute(connection, query, *args, timeout=timeout)

        if commits.pop(0):
            await execute(connection, query, *args, timeout=timeout)

        connection.terminate()
        raise ConnectionDoesNotExistError(
            "connection was closed in the middle of operation"
        )

    with (
        patch.object(
            type(processor),
            "_handle",
            autospec=True,
            side_effect=type(processor)._handle,
        ) as handle,
        patch.object(Connection, "execute", interrupt),
    ):
        if manual:
            handle.side_effect = ManualMemberReviewRequiredException()

        async with asyncio.timeout(15):
            try:
                status = await processor.process_next()

                while not handle.await_count:
                    await asyncio.sleep(0.01)
                    status = await processor.process_next()
            except DBAPIError:
                assert not commits
                raise

        assert not commits

        assert sum(call.args[0] is processor for call in handle.await_args_list) == 1

    return status


@pytest.mark.parametrize(
    ("committed", "resolution_committed"),
    [(False, False), (False, True), (True, False)],
)
@pytest.mark.usefixtures("reassessment")
async def test_disconnect_during_resolution(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    committed: bool,
    resolution_committed: bool,
) -> None:
    processor = await queue_request.get(MemberReassessmentProcessor)

    with pytest.raises(DBAPIError):
        await interrupt_commit(
            processor,
            committed=committed,
            resolution_committed=resolution_committed,
        )

    metrics = await queue_request.get(ReviewMetrics)
    queue = metrics.queues["reassessment"]
    assert queue.processing_failures == 1
    assert queue.resolution_failures == 1

    await check_recovery(migration_engine, committed, resolution_committed)


@pytest.mark.parametrize("committed", [False, True])
@pytest.mark.usefixtures("reassessment")
async def test_connection_refused_before_resolution(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    committed: bool,
) -> None:
    processor = await queue_request.get(MemberReassessmentProcessor)
    resolve = processor._resolve_attempt

    async def offline(
        identity: UUID, trigger: UUID, attempts: int, code: str
    ) -> ReassessmentJobStatus | None:
        with patch.object(
            migration_engine.sync_engine.pool,
            "connect",
            side_effect=ConnectionRefusedError(),
        ):
            return await resolve(identity, trigger, attempts, code)

    with (
        patch.object(
            MemberReassessmentProcessor, "_resolve_attempt", side_effect=offline
        ),
        pytest.raises(ConnectionRefusedError),
    ):
        await interrupt_commit(processor, committed=committed)

    await check_recovery(migration_engine, committed, resolution_committed=False)


async def check_recovery(
    migration_engine: AsyncEngine, committed: bool, resolution_committed: bool
) -> None:
    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        session = await request.get(AsyncSession)
        worker = await request.get(MemberReassessmentProcessor)

        async with session.begin():
            job = (await session.scalars(select(MemberReassessmentJobModel))).one()
            assert job.attempts == int(committed or resolution_committed)

            if committed:
                assert job.status is ReassessmentJobStatus.COMPLETED
                assert job.last_error_code is None
            else:
                assert job.status is ReassessmentJobStatus.PENDING
                assert (job.last_error_code is not None) == resolution_committed

                if resolution_committed:
                    assert job.next_attempt_at > job.created_at
                    job.next_attempt_at = job.created_at

        if not committed:
            assert await process_ready_job(worker) is ReassessmentJobStatus.COMPLETED

        await check_completed(request, attempts=1 + int(resolution_committed))


async def check_completed(request: AsyncContainer, *, attempts: int) -> None:
    processor = await request.get(MemberReassessmentProcessor)
    session = await request.get(AsyncSession)
    store = await request.get(EventStore)

    assert await processor.process_next() is None

    async with session.begin():
        job = (
            await session.scalars(
                select(MemberReassessmentJobModel).execution_options(
                    populate_existing=True
                )
            )
        ).one()
        assert job.status is ReassessmentJobStatus.COMPLETED
        assert job.attempts == attempts
        assert job.last_error_code is None

        member = await store.find_stream(MEMBER)
        assert member is not None
        assert len(await store.load(member)) == 3
        assert len(list(await session.scalars(select(OutboxMessageModel)))) == 2


@pytest.mark.parametrize("retry", [False, True])
@pytest.mark.usefixtures("reassessment")
async def test_another_worker_completes_before_resolution(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    retry: bool,
) -> None:
    first = await queue_request.get(MemberReassessmentProcessor)
    resolve = MemberReassessmentProcessor._resolve_attempt

    async def resolve_after_worker(
        processor: MemberReassessmentProcessor,
        identity: UUID,
        trigger: UUID,
        attempts: int,
        code: str,
    ) -> ReassessmentJobStatus | None:
        if processor is first and retry:
            await fail_once(request, second, identity, trigger)

        if processor is first:
            assert await process_ready_job(second) is ReassessmentJobStatus.COMPLETED

        return await resolve(processor, identity, trigger, attempts, code)

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        second = await request.get(MemberReassessmentProcessor)

        with patch.object(
            MemberReassessmentProcessor, "_resolve_attempt", resolve_after_worker
        ):
            status = await interrupt_commit(first, committed=False)

        assert status is (None if retry else ReassessmentJobStatus.COMPLETED)
        await check_completed(request, attempts=2 if retry else 1)


async def fail_once(
    request: AsyncContainer,
    processor: MemberReassessmentProcessor,
    identity: UUID,
    trigger: UUID,
) -> None:
    outbox = await request.get(Outbox)
    session = await request.get(AsyncSession)

    with patch.object(outbox, "add_many", side_effect=RuntimeError()):
        assert await process_ready_job(processor) is ReassessmentJobStatus.PENDING

    async with session.begin():
        job = await session.get(
            MemberReassessmentJobModel, (identity, trigger), populate_existing=True
        )
        assert job is not None
        assert job.attempts == 1
        job.next_attempt_at = job.created_at
