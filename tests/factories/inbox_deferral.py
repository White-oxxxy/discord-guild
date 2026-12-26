import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from unittest.mock import patch

from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.inbox_outbox.message import DeferralOutcome
from src.infra.adapters.inbox_outbox.processors.inbox import (
    InboxPollResult,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor


class FastHandlerFailure(RuntimeError):
    pass


@contextmanager
def reclaim_policy(policy: str) -> Iterator[None]:
    if policy not in {"pause", "guarded"}:
        yield
        return

    streak = ContextVar("streak", default=0)
    poll = ResilientInboxProcessor.process_next

    async def poll_next[T: InboxProcessor](
        handler: ResilientInboxProcessor[T], *, delay_ms: int
    ) -> InboxPollResult | CircuitBreakerSkipped | DeferralOutcome:
        consecutive = streak.get()
        streak.set(0)

        if consecutive == 8:
            await asyncio.sleep(0.05)
            consecutive = 0

        result = await poll(handler, delay_ms=delay_ms)

        if result in (DeferralOutcome.SKIPPED, DeferralOutcome.STALE):
            if policy == "pause":
                raise TimeoutError

            streak.set(consecutive + 1)

        return result

    with patch.object(ResilientInboxProcessor, "process_next", poll_next):
        yield
