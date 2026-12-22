from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import func, or_, select
from sqlalchemy.dialects.postgresql import distinct_on
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.db.models.inbox import InboxDeliveryModel


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxBacklogSnapshot:
    measured_at: datetime
    command: datetime | None
    evidence: datetime | None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxBacklogReader:
    _engine: AsyncEngine

    async def read(self) -> InboxBacklogSnapshot:
        row = InboxDeliveryModel
        key = (row.subscription, row.source_context, row.aggregate_type, row.queue_key)
        heads = (
            select(row.id)
            .ext(distinct_on(*key))
            .where(
                row.subscription.in_(
                    (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE)
                ),
                row.status.in_((MessageStatus.PENDING, MessageStatus.PROCESSING)),
            )
            .order_by(*key, row.event_created_at, row.id)
            .subquery()
        )

        oldest = func.min(row.created_at)
        statement = (
            select(
                func.now().label("measured_at"),
                oldest.filter(row.subscription == InboxSubscription.COMMAND).label(
                    "command"
                ),
                oldest.filter(row.subscription == InboxSubscription.EVIDENCE).label(
                    "evidence"
                ),
            )
            .join(heads, heads.c.id == row.id)
            .where(
                row.status == MessageStatus.PENDING,
                or_(row.next_attempt_at.is_(None), row.next_attempt_at <= func.now()),
            )
        )

        async with self._engine.connect() as connection:
            result = (await connection.execute(statement)).one()

        return InboxBacklogSnapshot(
            measured_at=result.measured_at,
            command=result.command.replace(tzinfo=UTC)
            if result.command is not None
            else None,
            evidence=result.evidence.replace(tzinfo=UTC)
            if result.evidence is not None
            else None,
        )
