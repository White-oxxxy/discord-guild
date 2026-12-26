from dataclasses import dataclass
from typing import NewType

from src.infra.adapters.circuit_breaker.breaker import (
    CircuitBreaker,
    CircuitBreakerSkipped,
)
from src.infra.adapters.inbox_outbox.message import DeferralOutcome
from src.infra.adapters.inbox_outbox.processors.inbox import (
    InboxPollResult,
    InboxProcessor,
)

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
    ) -> InboxPollResult | DeferralOutcome | CircuitBreakerSkipped:
        metrics = self._processor.selector.metrics

        try:
            result = await self._breaker.run(
                lambda: self._processor.process_with_recovery(delay_ms=delay_ms)
            )
        except Exception:
            if metrics is not None:
                metrics.polls["error"].inc()

            raise

        if metrics is None:
            return result

        if isinstance(result, CircuitBreakerSkipped):
            metrics.skipped.inc()
            outcome = "circuit_skipped"
        elif result is None:
            outcome = "empty"
        elif result is DeferralOutcome.SAVED:
            outcome = "deferred"
        else:
            outcome = result.value.lower()

        metrics.polls[outcome].inc()

        return result
