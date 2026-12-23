from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox

type Query = tuple[str, tuple[object, ...]]


async def capture_head(
    session: AsyncSession, inbox: Inbox, candidate: InboxCandidate | None
) -> Query:
    queries: list[Query] = []

    def record(
        _connection: object,
        _cursor: object,
        sql: str,
        params: tuple[object, ...],
        *args: object,
    ) -> None:
        queries.append((sql, params))

    async with session.begin():
        connection = await session.connection()
        event.listen(
            connection.sync_connection, "before_cursor_execute", record, once=True
        )
        if candidate is None:
            await inbox.try_first(subscription=InboxSubscription.COMMAND)
        else:
            await inbox.claim(candidate)

        await session.rollback()

    inbox.reset_selection()
    sql, params = queries[0]
    assert "inbox_deliveries" in sql and "ORDER BY" in sql and "FOR UPDATE" not in sql
    return sql, params
