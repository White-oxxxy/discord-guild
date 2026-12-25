from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from unittest.mock import patch

from sqlalchemy import Select, Subquery, event, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.adapters import candidate_reader
from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.candidate import (
    InboxCandidate,
    InboxCandidateCursor,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from tests.factories.depth_search import PageQuery, search_heads
from tests.factories.guild_barrier import GuildBarrierProbe
from tests.factories.retry_diagnostics import RetryDiagnostics, page_path


def barrier_exists() -> Select:
    return select(select(InboxProcessingBarrierModel.id).exists())


async def check_barriers(session: AsyncSession) -> bool:
    return bool(await session.scalar(barrier_exists()))


@contextmanager
def page_search(
    policy: str,
    *,
    projected: bool = False,
    query: PageQuery = PageQuery.IDS,
    diagnostics: RetryDiagnostics | None = None,
) -> Iterator[None]:
    original_heads = candidate_reader._heads
    original_read = SQLAlchemyInboxCandidateReader.read_page
    active: ContextVar[AsyncSession | None] = ContextVar(
        "filtered_session", default=None
    )

    def heads(
        subscription: InboxSubscription, excluded: Sequence[InboxCandidate]
    ) -> Subquery:
        session = active.get()
        if session is None:
            return original_heads(subscription, excluded)

        return search_heads(
            GuildBarrierProbe(session=session, projected=projected),
            subscription,
            excluded,
            query,
        )

    async def read_page(
        self: SQLAlchemyInboxCandidateReader,
        *,
        subscription: InboxSubscription,
        blocked: InboxCandidate | None,
        cursor: InboxCandidateCursor | None,
        size: int,
    ) -> InboxCandidatePage:
        filtered = policy == "filter"
        if policy == "preflight":
            if diagnostics is not None:
                diagnostics.attempts["exists"] += 1
            filtered = await check_barriers(self._session)

        if diagnostics is not None:
            diagnostics.attempts["select"] += 1
            diagnostics.attempts[page_path.get()] += 1

        token = active.set(self._session if filtered else None)
        try:
            return await original_read(
                self,
                subscription=subscription,
                blocked=blocked,
                cursor=cursor,
                size=size,
            )
        finally:
            active.reset(token)

    with (
        patch.object(candidate_reader, "_heads", heads),
        patch.object(SQLAlchemyInboxCandidateReader, "read_page", read_page),
    ):
        yield


async def explain_page(
    session: AsyncSession,
    reader: SQLAlchemyInboxCandidateReader,
    *,
    trace: str | None = None,
) -> list[str]:
    queries: list[Select] = []

    def capture(connection: object, statement: object, *args: object) -> None:
        if isinstance(statement, Select):
            queries.append(statement)

    conn = await session.connection()
    event.listen(conn.sync_connection, "before_execute", capture)
    try:
        await reader.read_page(
            subscription=InboxSubscription.COMMAND, blocked=None, cursor=None, size=16
        )
    finally:
        event.remove(conn.sync_connection, "before_execute", capture)

    summaries: list[str] = []
    for query in queries:
        sql = query.compile(
            dialect=conn.dialect, compile_kwargs={"literal_binds": True}
        )
        result = await conn.exec_driver_sql(f"EXPLAIN ANALYZE {sql}")
        lines = [line.strip() for line in result.scalars()]
        if trace is not None and len(summaries) == len(queries) - 1:
            print(f"\nplan-start {trace}", *lines, "plan-end", sep="\n", flush=True)

        summary = [
            line
            for line in lines
            if line.startswith(
                (
                    "KV rows read:",
                    "rows decoded from KV:",
                    "bytes read from KV:",
                    "KV gRPC calls:",
                    "KV bytes read:",
                    "cumulative time spent in KV:",
                    "execution time:",
                )
            )
        ]
        indexes = sorted(
            {line.split("table: ")[1].split()[0] for line in lines if "table: " in line}
        )
        summaries.append(
            (" ".join(summary) or str(lines[:12])) + " indexes=" + ",".join(indexes)
        )

    return summaries
