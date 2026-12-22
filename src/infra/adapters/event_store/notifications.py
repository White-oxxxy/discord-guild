import asyncio
from dataclasses import dataclass, field

from sqlalchemy import CursorResult, event
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, SessionTransaction
from sqlalchemy.sql.dml import Insert

from src.infra.adapters.event_store.metrics import ReviewQueue


@dataclass(
    slots=True,
    kw_only=True,
)
class ReviewNotifications:
    ready: dict[ReviewQueue, asyncio.Event] = field(
        default_factory=lambda: {
            "reassessment": asyncio.Event(),
            "reevaluation": asyncio.Event(),
        },
        init=False,
    )

    def attach(self, session: AsyncSession) -> None:
        if ReviewNotifications in session.info:
            return

        pending: dict[SessionTransaction, set[ReviewQueue]] = {}
        session.info[ReviewNotifications] = pending

        @event.listens_for(session.sync_session, "after_commit")
        def committed(current: Session) -> None:
            transaction = current.get_nested_transaction() or current.get_transaction()

            if transaction is None or transaction not in pending:
                return

            queues = pending.pop(transaction)

            if transaction.parent is not None:
                pending.setdefault(transaction.parent, set()).update(queues)
                return

            for queue in queues:
                self.ready[queue].set()

        @event.listens_for(session.sync_session, "after_transaction_end")
        def ended(_session: Session, transaction: SessionTransaction) -> None:
            pending.pop(transaction, None)


async def insert_jobs(
    session: AsyncSession, statement: Insert, queue: ReviewQueue
) -> None:
    pending: dict[SessionTransaction, set[ReviewQueue]] | None = session.info.get(
        ReviewNotifications
    )

    if pending is None:
        await session.execute(statement)
        return

    result = await session.execute(statement.execution_options(preserve_rowcount=True))

    if isinstance(result, CursorResult) and result.rowcount > 0:
        current = session.sync_session
        transaction = current.get_nested_transaction() or current.get_transaction()

        if transaction is not None:
            pending.setdefault(transaction, set()).add(queue)
