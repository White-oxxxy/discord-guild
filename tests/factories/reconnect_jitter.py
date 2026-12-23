import asyncio
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from random import Random
from time import monotonic
from typing import TextIO
from unittest.mock import patch

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.circuit_breaker.breaker import (
    CircuitBreaker,
    CircuitBreakerSkipped,
)
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.inbox_outbox.message import MessageStatus
from tests.factories.inbox_pool import PoolProbe


@contextmanager
def observe_recovery(
    engine: AsyncEngine, trace: TextIO, *, mode: str, seed: int
) -> Iterator[None]:
    probe = PoolProbe(prepare=True)
    backoff = Random(seed)
    jitter = Random(1000 + seed)
    original = CircuitBreaker.run

    def record(result: object) -> None:
        if result is MessageStatus.PROCESSED:
            print("committed", monotonic(), file=trace)

    async def measured[T](
        breaker: CircuitBreaker, operation: Callable[[], Awaitable[T]]
    ) -> T | CircuitBreakerSkipped:
        async def attempt() -> T:
            if breaker.state == CircuitState.HALF_OPEN:
                print("probe", monotonic(), file=trace)
                if mode == "jitter":
                    await asyncio.sleep(jitter.uniform(0, 0.5))

            return await operation()

        result = await original(breaker, attempt)
        record(result)
        return result

    event.listen(engine.sync_engine, "connect", probe.connect, insert=True)
    with (
        patch.object(CircuitBreaker, "run", measured),
        patch("src.infra.adapters.circuit_breaker.breaker.uniform", backoff.uniform),
    ):
        yield
