import asyncio
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.command.member.reevaluate_member_reconciliation.command import (
    ReevaluateMemberReconciliationCommand,
)
from src.application.command.member.reevaluate_member_reconciliation.handler import (
    ReevaluateMemberReconciliationCommandHandler,
)
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.bootstrap.ioc.container import create_container
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
)
from src.domain.event_store.base import EventStore
from src.domain.event_store.exception import OptimisticLockException
from src.domain.values.aggregate import AggregateVersion
from src.infra.adapters.event_store.processor import (
    MemberReassessmentProcessor,
    MemberReevaluationProcessor,
)
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reassessment import (
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.member_reconciliation import MemberOpenReconciliationModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.fixtures.member_reassessment import (
    MEMBER,
    process_ready_job,
    run_paused_worker,
)
from tests.ioc.database import engine_provider


@pytest.fixture
async def ready_confirmation(
    late_confirmation: MemberJoinTimeObservedDomainEvent,
    queue_request: AsyncContainer,
) -> MemberJoinTimeObservedDomainEvent:
    loss = await queue_request.get(MemberReassessmentProcessor)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)

    for _ in range(2):
        assert await process_ready_job(loss) is ReassessmentJobStatus.COMPLETED

    async with session.begin():
        await store.save([late_confirmation], expected_version=AggregateVersion(4))
        jobs = list(await session.scalars(select(MemberReevaluationJobModel)))
        assert len(jobs) == 2
        assert jobs[0].opening_event_id == jobs[1].opening_event_id

    return late_confirmation


@pytest.mark.parametrize("withdraw", [False, True])
async def test_two_workers_recheck_latest_support(
    ready_confirmation: MemberJoinTimeObservedDomainEvent,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    withdraw: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    processor = await queue_request.get(MemberReevaluationProcessor)
    first_ready, second_ready = asyncio.Event(), asyncio.Event()
    resume = asyncio.Event()

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as first,
        app() as second,
        asyncio.timeout(20),
        asyncio.TaskGroup() as group,
    ):
        for request, ready in ((first, first_ready), (second, second_ready)):
            group.create_task(
                run_paused_worker(request, ready, resume, MemberReevaluationProcessor)
            )

        await first_ready.wait()
        await second_ready.wait()

        if withdraw:
            invalidated = MemberEvidenceInvalidatedDomainEvent(
                aggregate_id=ready_confirmation.aggregate_id,
                aggregate_version=AggregateVersion(6),
                key=ready_confirmation.key,
                observation_id=ready_confirmation.evidence.observation.observation_id,
                reason="withdrawn",
            )
            async with session.begin():
                await store.save([invalidated], expected_version=AggregateVersion(5))

        resume.set()

    if withdraw:
        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED

    assert await processor.process_next() is None

    async with session.begin():
        jobs = list(await session.scalars(select(MemberReevaluationJobModel)))
        assert len(jobs) == (3 if withdraw else 2)
        assert all(
            job.status is ReassessmentJobStatus.COMPLETED and job.attempts == 1
            for job in jobs
        )

        member = await store.find_stream(MEMBER)
        assert member is not None
        restored = GuildMemberAggregate.rehydrate(await store.load(member))
        opened = await session.scalar(select(MemberOpenReconciliationModel))
        decisions = list(
            await session.scalars(
                select(DomainEventModel.event_id).where(
                    DomainEventModel.event_type
                    == MemberReconciliationAcceptedDomainEvent.event_name
                )
            )
        )
        messages = list(await session.scalars(select(OutboxMessageModel.event_id)))

        if withdraw:
            assert opened is not None
            assert restored.joined_at is None
            assert len(decisions) == 1
            assert len(messages) == 2
            assert await journal.latest_position("11") == 5
        else:
            assert opened is None
            assert restored.joined_at == ready_confirmation.evidence.joined_at
            assert len(decisions) == 2
            assert len(messages) == 3
            assert await journal.latest_position("11") == 6


@pytest.mark.parametrize("conflict", ["optimistic", "serialization"])
async def test_retry_repeats_same_job_without_republishing(
    ready_confirmation: MemberJoinTimeObservedDomainEvent,
    queue_request: AsyncContainer,
    conflict: str,
) -> None:
    session = await queue_request.get(AsyncSession)
    processor = await queue_request.get(MemberReevaluationProcessor)
    handler = await queue_request.get(ReevaluateMemberReconciliationCommandHandler)
    handle = handler.handle
    calls = 0

    async def interrupt(command: ReevaluateMemberReconciliationCommand) -> None:
        nonlocal calls
        calls += 1
        await handle(command)

        if calls == 1:
            if conflict == "optimistic":
                raise OptimisticLockException()

            await session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

    with patch.object(type(handler), "handle", side_effect=interrupt):
        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED

    assert calls == 2
    assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED
    assert await processor.process_next() is None

    async with session.begin():
        jobs = list(await session.scalars(select(MemberReevaluationJobModel)))
        assert all(job.attempts == 1 for job in jobs)
        assert len(list(await session.scalars(select(OutboxMessageModel)))) == 3


@pytest.mark.parametrize("attempts", [0, 4])
async def test_failed_publication_rolls_back_decision(
    ready_confirmation: MemberJoinTimeObservedDomainEvent,
    queue_request: AsyncContainer,
    attempts: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    processor = await queue_request.get(MemberReevaluationProcessor)
    outbox = await queue_request.get(Outbox)
    expected = (
        ReassessmentJobStatus.FAILED if attempts else ReassessmentJobStatus.PENDING
    )

    async with session.begin():
        for job in await session.scalars(select(MemberReevaluationJobModel)):
            job.attempts = attempts

    with patch.object(outbox, "add_many", side_effect=RuntimeError()):
        assert await process_ready_job(processor) is expected

    async with session.begin():
        (failed,) = await session.scalars(
            select(MemberReevaluationJobModel)
            .where(MemberReevaluationJobModel.last_error_code.is_not(None))
            .execution_options(populate_existing=True)
        )
        assert failed.status is expected
        assert failed.attempts == attempts + 1
        assert failed.last_error_code == "RuntimeError"
        assert failed.next_attempt_at > failed.created_at
        assert await session.scalar(select(MemberOpenReconciliationModel)) is not None
        assert len(list(await session.scalars(select(OutboxMessageModel)))) == 2


async def test_completed_check_can_wait_for_a_later_trigger(
    late_confirmation: MemberJoinTimeObservedDomainEvent,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    loss = await queue_request.get(MemberReassessmentProcessor)
    processor = await queue_request.get(MemberReevaluationProcessor)

    assert await process_ready_job(loss) is ReassessmentJobStatus.COMPLETED
    assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED
    assert await processor.process_next() is None

    async with session.begin():
        assert await session.scalar(select(MemberOpenReconciliationModel)) is not None
        assert len(list(await session.scalars(select(OutboxMessageModel)))) == 2
        await store.save([late_confirmation], expected_version=AggregateVersion(4))

    assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED
    assert await processor.process_next() is None

    async with session.begin():
        assert await session.scalar(select(MemberOpenReconciliationModel)) is None
        assert len(list(await session.scalars(select(OutboxMessageModel)))) == 3
        member = await store.find_stream(MEMBER)
        assert member is not None
        restored = GuildMemberAggregate.rehydrate(await store.load(member))
        assert restored.joined_at == late_confirmation.evidence.joined_at
