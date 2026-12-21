from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.application.command.member.reassess_member_reconciliation.handler import (
    ReassessMemberReconciliationCommandHandler,
)
from src.application.command.member.review.exception import (
    ManualMemberReviewRequiredException,
)
from src.domain.event_store.base import EventStore
from src.domain.event_store.exception import OptimisticLockException
from src.infra.adapters.event_store.metrics import ReviewMetrics
from src.infra.adapters.event_store.processor import MemberReassessmentProcessor
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.outbox import OutboxMessageModel
from tests.fixtures.member_reassessment import MEMBER, process_ready_job


@pytest.mark.parametrize("conflict", ["optimistic", "serialization"])
async def test_job_retries_whole_transaction(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
    conflict: str,
) -> None:
    session = await queue_request.get(AsyncSession)
    processor = await queue_request.get(MemberReassessmentProcessor)
    handler = await queue_request.get(ReassessMemberReconciliationCommandHandler)
    handle = handler.handle
    calls = 0

    async def interrupt(command: ReassessMemberReconciliationCommand) -> None:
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

    metrics = await queue_request.get(ReviewMetrics)
    queue = metrics.queues["reassessment"]
    assert queue.optimistic_retries == int(conflict == "optimistic")
    assert queue.processing_failures == 0
    assert calls == 2
    assert await processor.process_next() is None

    async with session.begin():
        job = await session.get(
            MemberReassessmentJobModel,
            (reassessment.result_event_id, reassessment.trigger_event_id),
        )
        assert job is not None and job.status is ReassessmentJobStatus.COMPLETED
        assert job.attempts == 1
        assert len(list(await session.scalars(select(OutboxMessageModel)))) == 2


@pytest.mark.parametrize("attempts", [0, 4])
async def test_failure_rolls_back_and_limits_retries(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
    attempts: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    processor = await queue_request.get(MemberReassessmentProcessor)
    outbox = await queue_request.get(Outbox)
    store = await queue_request.get(EventStore)
    key = (reassessment.result_event_id, reassessment.trigger_event_id)

    async with session.begin():
        job = await session.get(MemberReassessmentJobModel, key)
        assert job is not None
        job.attempts = attempts

    expected = (
        ReassessmentJobStatus.FAILED if attempts else ReassessmentJobStatus.PENDING
    )

    with patch.object(outbox, "add_many", side_effect=RuntimeError()):
        assert await process_ready_job(processor) is expected

    async with session.begin():
        await session.refresh(job)
        assert job.status is expected
        assert job.last_error_code == "RuntimeError"
        assert job.attempts == attempts + 1
        assert job.next_attempt_at > job.created_at
        member = await store.find_stream(MEMBER)
        assert member is not None
        assert len(await store.load(member)) == 2
        assert len(list(await session.scalars(select(OutboxMessageModel)))) == 1
        job.next_attempt_at = job.created_at

    if attempts:
        assert await processor.process_next() is None
    else:
        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED


async def test_processor_skips_locked_job_and_routes_manual_review(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
) -> None:
    session = await queue_request.get(AsyncSession)
    processor = await queue_request.get(MemberReassessmentProcessor)

    async with migration_engine.begin() as writer:
        await writer.execute(select(MemberReassessmentJobModel).with_for_update())
        assert await processor.process_next() is None

    with patch.object(
        ReassessMemberReconciliationCommandHandler,
        "handle",
        side_effect=ManualMemberReviewRequiredException(),
    ):
        assert await process_ready_job(processor) is ReassessmentJobStatus.MANUAL

    assert await processor.process_next() is None

    async with session.begin():
        job = await session.get(
            MemberReassessmentJobModel,
            (reassessment.result_event_id, reassessment.trigger_event_id),
        )
        assert job is not None and job.status is ReassessmentJobStatus.MANUAL
        assert job.attempts == 1
        assert job.last_error_code == "ManualMemberReviewRequiredException"
