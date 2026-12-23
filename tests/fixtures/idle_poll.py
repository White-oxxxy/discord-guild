from contextvars import ContextVar
from dataclasses import dataclass
from time import monotonic
from typing import Any

import pytest
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import AsyncAdaptedQueuePool

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter


@dataclass(
    slots=True,
    kw_only=True,
)
class PollTiming:
    total: float = 0
    checkout: float = 0
    acquire: float = 0
    sql: float = 0
    commit: float = 0
    checkouts: int = 0
    statements: int = 0
    commits: int = 0
    misses: int = 0
    fresh: int = 0
    occupied: int = 0
    conflicts: int = 0


def trace_polls(
    engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> ContextVar[PollTiming]:
    current = ContextVar[PollTiming]("poll")
    started = ContextVar[float]("statement_start")
    pool = engine.pool
    assert isinstance(pool, AsyncAdaptedQueuePool)
    dialect = engine.sync_engine.dialect
    acquire = pool._do_get
    checkout = pool.connect
    commit = dialect.do_commit
    claim = SQLAlchemyInboxAdapter.claim

    def get_slot() -> Any:
        sample = current.get()
        sample.occupied = max(sample.occupied, pool.checkedout())
        start = monotonic()
        result = acquire()
        sample.acquire += monotonic() - start
        return result

    def connect() -> Any:
        sample = current.get()
        start = monotonic()
        result = checkout()
        sample.checkout += monotonic() - start
        sample.checkouts += 1
        return result

    def finish(connection: Any) -> None:
        sample = current.get()
        start = monotonic()
        commit(connection)
        sample.commit += monotonic() - start
        sample.commits += 1

    async def probe(*args: Any, **kwargs: Any) -> Any:
        result = await claim(*args, **kwargs)
        if result is None:
            current.get().misses += 1
        return result

    monkeypatch.setattr(pool, "_do_get", get_slot)
    monkeypatch.setattr(pool, "connect", connect)
    monkeypatch.setattr(dialect, "do_commit", finish)
    monkeypatch.setattr(SQLAlchemyInboxAdapter, "claim", probe)

    @event.listens_for(engine.sync_engine, "connect")
    def fresh(*args: object) -> None:
        current.get().fresh += 1

    @event.listens_for(engine.sync_engine, "handle_error")
    def error(context: Any) -> None:
        if getattr(context.original_exception, "sqlstate", None) == "40001":
            current.get().conflicts += 1

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def start_sql(*args: object) -> None:
        started.set(monotonic())

    @event.listens_for(engine.sync_engine, "after_cursor_execute")
    def end_sql(*args: object) -> None:
        sample = current.get()
        sample.sql += monotonic() - started.get()
        sample.statements += 1

    return current
