from dataclasses import dataclass, field
from datetime import datetime

from sqlalchemy import and_, func, literal, select, union_all
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.event_store.metrics import (
    ReviewQueue,
)
from src.infra.adapters.metrics.inbox_backlog import InboxBacklogSnapshot
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QueueBacklog:
    queue: ReviewQueue
    ready: int
    delayed: int
    manual: int
    failed: int
    oldest_ready_at: datetime | None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BacklogSnapshot:
    measured_at: datetime
    queues: tuple[QueueBacklog, ...]


@dataclass(
    slots=True,
    kw_only=True,
)
class BacklogMetrics:
    backlog: BacklogSnapshot | None = field(default=None, init=False)
    inbox: InboxBacklogSnapshot | None = field(default=None, init=False)


def _counts(
    queue: ReviewQueue,
    model: type[MemberReassessmentJobModel | MemberReevaluationJobModel],
):
    pending = model.status == ReassessmentJobStatus.PENDING
    ready = and_(pending, model.next_attempt_at <= func.now())
    delayed = and_(pending, model.next_attempt_at > func.now())

    return select(
        literal(queue).label("queue"),
        func.now().label("measured_at"),
        func.count().filter(ready).label("ready"),
        func.count().filter(delayed).label("delayed"),
        func.count()
        .filter(model.status == ReassessmentJobStatus.MANUAL)
        .label("manual"),
        func.count()
        .filter(model.status == ReassessmentJobStatus.FAILED)
        .label("failed"),
        func.min(model.next_attempt_at).filter(ready).label("oldest_ready_at"),
    ).where(
        model.status.in_(
            (
                ReassessmentJobStatus.PENDING,
                ReassessmentJobStatus.MANUAL,
                ReassessmentJobStatus.FAILED,
            )
        )
    )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BacklogReader:
    _engine: AsyncEngine

    async def read(self) -> BacklogSnapshot:
        statement = union_all(
            _counts("reassessment", MemberReassessmentJobModel),
            _counts("reevaluation", MemberReevaluationJobModel),
        )

        async with self._engine.connect() as connection:
            rows = (await connection.execute(statement)).all()

        return BacklogSnapshot(
            measured_at=rows[0].measured_at,
            queues=tuple(
                QueueBacklog(
                    queue=row.queue,
                    ready=row.ready,
                    delayed=row.delayed,
                    manual=row.manual,
                    failed=row.failed,
                    oldest_ready_at=row.oldest_ready_at,
                )
                for row in rows
            ),
        )
