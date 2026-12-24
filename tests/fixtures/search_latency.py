from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import monotonic
from typing import Any
from unittest.mock import patch

from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import AsyncAdaptedQueuePool

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


@dataclass(
    slots=True,
    kw_only=True,
)
class SearchTiming:
    slots: list[float] = field(default_factory=list)
    checkouts: list[float] = field(default_factory=list)
    commits: list[float] = field(default_factory=list)
    gaps: list[list[float]] = field(default_factory=list)
    missed_at: float | None = None
    checkout: float = 0
    commit: float = 0


timing = ContextVar[SearchTiming | None]("search_timing", default=None)


def page_started() -> None:
    sample = timing.get()
    if sample is None or sample.missed_at is None:
        return

    elapsed = (monotonic() - sample.missed_at) * 1000
    sample.gaps.append([elapsed, sample.commit, sample.checkout])
    sample.missed_at = None


@contextmanager
def trace_latency(engine: AsyncEngine) -> Iterator[None]:
    pool = engine.pool
    assert isinstance(pool, AsyncAdaptedQueuePool)
    dialect = engine.sync_engine.dialect
    acquire = pool._do_get
    connect = pool.connect
    commit = dialect.do_commit
    first = SQLAlchemyInboxAdapter.try_first

    def slot() -> Any:
        start = monotonic()
        result = acquire()
        sample = timing.get()
        if sample is not None:
            sample.slots.append((monotonic() - start) * 1000)
        return result

    def checkout() -> Any:
        start = monotonic()
        result = connect()
        sample = timing.get()
        if sample is not None:
            duration = (monotonic() - start) * 1000
            sample.checkouts.append(duration)
            if sample.missed_at is not None:
                sample.checkout += duration
        return result

    def finish(connection: Any) -> None:
        start = monotonic()
        commit(connection)
        sample = timing.get()
        if sample is not None:
            duration = (monotonic() - start) * 1000
            sample.commits.append(duration)
            if sample.missed_at is not None:
                sample.commit += duration

    async def direct(
        adapter: SQLAlchemyInboxAdapter, *, subscription: InboxSubscription
    ) -> BaseIntegrationEvent | InboxCandidate | None:
        result = await first(adapter, subscription=subscription)
        sample = timing.get()
        if sample is not None and isinstance(result, InboxCandidate):
            sample.missed_at = monotonic()
            sample.checkout = sample.commit = 0
        return result

    with (
        patch.object(pool, "_do_get", slot),
        patch.object(pool, "connect", checkout),
        patch.object(dialect, "do_commit", finish),
        patch.object(SQLAlchemyInboxAdapter, "try_first", direct),
    ):
        yield
