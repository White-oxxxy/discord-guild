import asyncio
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from typing import override

from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric

from src.infra.adapters.circuit_breaker.breaker import CircuitBreaker
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.event_store.metrics import (
    QueueMetrics,
    ReviewMetrics,
    ReviewQueue,
)
from src.infra.adapters.metrics.exception import MetricsSnapshotUnavailableException
from src.infra.db.models.member_reassessment import ReassessmentJobStatus

QUEUES: tuple[ReviewQueue, ...] = ("reassessment", "reevaluation")
SKIP_REASONS = ("invalid", "expired", "circuit_open")


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CircuitSnapshot:
    state: CircuitState
    openings: int
    probes: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReviewSnapshot(CircuitSnapshot):
    queues: dict[ReviewQueue, QueueMetrics]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
    eq=False,
)
class CircuitMetricsCollector:
    _breaker: CircuitBreaker
    _loop: asyncio.AbstractEventLoop
    _timeout: float

    def _snapshot(self) -> CircuitSnapshot:
        return CircuitSnapshot(
            state=self._breaker.state,
            openings=self._breaker.openings,
            probes=self._breaker.probes,
        )

    def _read[T](self, snapshot: Callable[[], T]) -> T:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop is self._loop:
            return snapshot()

        async def capture() -> T:
            return snapshot()

        request = capture()

        try:
            pending = asyncio.run_coroutine_threadsafe(request, self._loop)
        except RuntimeError as error:
            request.close()
            raise MetricsSnapshotUnavailableException from error

        try:
            return pending.result(timeout=self._timeout)
        except (RuntimeError, TimeoutError) as error:
            pending.cancel()
            raise MetricsSnapshotUnavailableException from error

    def collect(self) -> Iterator[Metric]:
        yield from self._circuit_breaker(self._read(self._snapshot))

    @staticmethod
    def _circuit_breaker(snapshot: CircuitSnapshot) -> Iterator[Metric]:
        prefix = "discord_guild_circuit_breaker_"
        state = GaugeMetricFamily(
            prefix + "state", "Current circuit state", labels=["dependency", "state"]
        )

        for value in CircuitState:
            state.add_metric(["cockroachdb", value.value], int(value is snapshot.state))

        yield state

        openings = CounterMetricFamily(
            prefix + "openings", "Scheduled circuit pauses", labels=["dependency"]
        )
        openings.add_metric(["cockroachdb"], snapshot.openings)
        yield openings

        probes = CounterMetricFamily(
            prefix + "probes", "Admitted recovery probes", labels=["dependency"]
        )
        probes.add_metric(["cockroachdb"], snapshot.probes)
        yield probes


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
    eq=False,
)
class ReviewMetricsCollector(CircuitMetricsCollector):
    _metrics: ReviewMetrics

    @override
    def _snapshot(self) -> ReviewSnapshot:
        queues: dict[ReviewQueue, QueueMetrics] = {}

        for name in QUEUES:
            current = self._metrics.queues[name]
            queues[name] = replace(
                current,
                signals_skipped=current.signals_skipped.copy(),
                outcomes=current.outcomes.copy(),
            )

        return ReviewSnapshot(
            queues=queues,
            state=self._breaker.state,
            openings=self._breaker.openings,
            probes=self._breaker.probes,
        )

    @override
    def collect(self) -> Iterator[Metric]:
        snapshot = self._read(self._snapshot)
        yield from self._review(snapshot)
        yield from self._circuit_breaker(snapshot)

    @staticmethod
    def _review(snapshot: ReviewSnapshot) -> Iterator[Metric]:
        prefix = "discord_guild_review_"
        received = CounterMetricFamily(
            prefix + "signals_received", "Received review signals", labels=["queue"]
        )
        skipped = CounterMetricFamily(
            prefix + "signals_skipped",
            "Skipped review signals",
            labels=["queue", "reason"],
        )
        age = GaugeMetricFamily(
            prefix + "last_signal_age_seconds",
            "Signal age at receipt",
            labels=["queue"],
        )
        last_poll = GaugeMetricFamily(
            prefix + "last_successful_poll_timestamp_seconds",
            "Unix time of the last normally returned poll",
            labels=["queue"],
        )
        empty = CounterMetricFamily(
            prefix + "polls_without_job", "Polls returning no job", labels=["queue"]
        )
        outcomes = CounterMetricFamily(
            prefix + "outcomes", "Returned job statuses", labels=["queue", "status"]
        )
        processing = CounterMetricFamily(
            prefix + "processing_failures",
            "Failed processing operations",
            labels=["queue"],
        )
        resolution = CounterMetricFamily(
            prefix + "resolution_failures",
            "Failed outcome resolutions",
            labels=["queue"],
        )
        retries = CounterMetricFamily(
            prefix + "optimistic_retries", "Optimistic lock retries", labels=["queue"]
        )

        for queue, metrics in snapshot.queues.items():
            received.add_metric([queue], metrics.signals_received)
            empty.add_metric([queue], metrics.polls_without_job)
            processing.add_metric([queue], metrics.processing_failures)
            resolution.add_metric([queue], metrics.resolution_failures)
            retries.add_metric([queue], metrics.optimistic_retries)

            for reason in SKIP_REASONS:
                skipped.add_metric([queue, reason], metrics.signals_skipped[reason])

            for status in ReassessmentJobStatus:
                outcomes.add_metric([queue, status.value], metrics.outcomes[status])

            if metrics.last_signal_age_seconds is not None:
                age.add_metric([queue], metrics.last_signal_age_seconds)

            if metrics.last_successful_poll_timestamp is not None:
                last_poll.add_metric([queue], metrics.last_successful_poll_timestamp)

        yield from (
            received,
            skipped,
            age,
            last_poll,
            empty,
            outcomes,
            processing,
            resolution,
            retries,
        )
