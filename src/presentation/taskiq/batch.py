import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from time import monotonic, time

from dishka import AsyncContainer

from src.infra.adapters.circuit_breaker.breaker import (
    CircuitBreaker,
    CircuitBreakerSkipped,
)
from src.infra.adapters.event_store.metrics import ReviewMetrics
from src.infra.adapters.event_store.processor import MemberReviewProcessor
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.taskiq.settings import WorkerSettings
from src.presentation.taskiq.validator import SignalValidator

logger = logging.getLogger(__name__)


class WorkerShutdown:
    def __init__(self) -> None:
        self.event = asyncio.Event()


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReviewBatch:
    _app: AsyncContainer
    _settings: WorkerSettings
    _shutdown: WorkerShutdown
    _breaker: CircuitBreaker
    _metrics: ReviewMetrics

    async def run(
        self,
        processor: type[MemberReviewProcessor],
        created_at: object,
    ) -> None:
        age = SignalValidator.age_seconds(created_at, now=datetime.now(UTC))
        metrics = self._metrics.queues[processor.queue]
        metrics.signals_received += 1
        metrics.last_signal_age_seconds = age

        if age is None or age > self._settings.signal_max_age_seconds:
            reason = "invalid" if age is None else "expired"
            metrics.signals_skipped[reason] += 1
            logger.warning(
                "Skipping expired or invalid review signal",
                extra={
                    "log_type": LogType.DEV,
                    "operation": processor.queue,
                    "outcome": reason,
                },
            )
            return

        deadline = monotonic() + self._settings.batch_timeout_seconds

        for _ in range(self._settings.batch_size):
            if self._shutdown.event.is_set() or monotonic() >= deadline:
                return

            async with self._app() as request:
                handler = await request.get(processor)

                if self._shutdown.event.is_set() or monotonic() >= deadline:
                    return

                processed = await self._breaker.run(lambda: self._poll(handler))

                if isinstance(processed, CircuitBreakerSkipped):
                    metrics.signals_skipped["circuit_open"] += 1
                    return

                if not processed:
                    return

    async def _poll(self, handler: MemberReviewProcessor) -> bool:
        status = await handler.process_next()
        metrics = self._metrics.queues[handler.queue]
        metrics.last_successful_poll_timestamp = time()

        if status is None:
            metrics.polls_without_job += 1
            return False

        metrics.outcomes[status] += 1
        return True
