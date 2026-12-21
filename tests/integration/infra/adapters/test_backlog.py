from datetime import timedelta

from dishka import AsyncContainer
from sqlalchemy import func, insert, update
from sqlalchemy.ext.asyncio import AsyncEngine

from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.infra.adapters.metrics.backlog import BacklogReader
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)


async def test_backlog_tracks_readiness_and_terminal_states(
    queue_request: AsyncContainer,
    reassessment: ReassessMemberReconciliationCommand,
) -> None:
    engine = await queue_request.get(AsyncEngine)
    reader = BacklogReader(_engine=engine)

    async with engine.begin() as connection:
        await connection.execute(
            update(MemberReassessmentJobModel).values(
                next_attempt_at=func.now() - timedelta(minutes=5)
            )
        )
        await connection.execute(
            insert(MemberReevaluationJobModel).values(
                opening_event_id=reassessment.result_event_id,
                trigger_event_id=reassessment.trigger_event_id,
                next_attempt_at=func.now() + timedelta(minutes=5),
            )
        )

    snapshot = await reader.read()
    queues = {item.queue: item for item in snapshot.queues}
    first = queues["reassessment"]
    second = queues["reevaluation"]

    assert (first.ready, first.delayed) == (1, 0)
    assert first.oldest_ready_at is not None
    assert snapshot.measured_at - first.oldest_ready_at >= timedelta(minutes=5)
    assert (second.ready, second.delayed) == (0, 1)
    assert second.oldest_ready_at is None

    for status in (
        ReassessmentJobStatus.MANUAL,
        ReassessmentJobStatus.FAILED,
        ReassessmentJobStatus.COMPLETED,
    ):
        async with engine.begin() as connection:
            await connection.execute(
                update(MemberReassessmentJobModel).values(status=status)
            )

        snapshot = await reader.read()
        item = next(q for q in snapshot.queues if q.queue == "reassessment")
        assert item.ready == item.delayed == 0
        assert item.oldest_ready_at is None
        assert item.manual == int(status == ReassessmentJobStatus.MANUAL)
        assert item.failed == int(status == ReassessmentJobStatus.FAILED)
