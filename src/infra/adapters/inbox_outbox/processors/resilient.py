from dataclasses import dataclass
from typing import NewType

from src.infra.adapters.circuit_breaker.breaker import (
    CircuitBreaker,
    CircuitBreakerSkipped,
)
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor

InboxCircuitBreaker = NewType("InboxCircuitBreaker", CircuitBreaker)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ResilientInboxProcessor[T: InboxProcessor]:
    _processor: T
    _breaker: InboxCircuitBreaker

    async def process_next(
        self, *, delay_ms: int
    ) -> MessageStatus | CircuitBreakerSkipped | None:
        result = await self._breaker.run(
            lambda: self._processor.process_with_recovery(delay_ms=delay_ms)
        )

        if isinstance(result, CircuitBreakerSkipped):
            metrics = self._processor.selector.metrics

            if metrics is not None:
                metrics.skipped.inc()

        return result
