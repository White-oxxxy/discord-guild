from collections.abc import Iterator
from dataclasses import dataclass

from prometheus_client.core import GaugeMetricFamily, Metric

from src.infra.adapters.metrics.backlog import BacklogMetrics


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
    eq=False,
)
class BacklogCollector:
    _metrics: BacklogMetrics

    def collect(self) -> Iterator[Metric]:
        yield from self._review()
        yield from self._inbox()

    def _review(self) -> Iterator[Metric]:
        snapshot = self._metrics.backlog

        if snapshot is None:
            return

        prefix = "discord_guild_review_"
        jobs = GaugeMetricFamily(
            prefix + "jobs", "Jobs at last snapshot", labels=["queue", "state"]
        )
        age = GaugeMetricFamily(
            prefix + "oldest_ready_age_seconds",
            "Age since readiness at last snapshot",
            labels=["queue"],
        )

        for item in snapshot.queues:
            jobs.add_metric([item.queue, "ready"], item.ready)
            jobs.add_metric([item.queue, "delayed"], item.delayed)
            jobs.add_metric([item.queue, "manual"], item.manual)
            jobs.add_metric([item.queue, "failed"], item.failed)

            if item.oldest_ready_at is not None:
                seconds = (snapshot.measured_at - item.oldest_ready_at).total_seconds()
                age.add_metric([item.queue], seconds)

        yield jobs
        yield age
        yield GaugeMetricFamily(
            prefix + "backlog_snapshot_timestamp_seconds",
            "Database time of last successful backlog snapshot",
            value=snapshot.measured_at.timestamp(),
        )

    def _inbox(self) -> Iterator[Metric]:
        snapshot = self._metrics.inbox

        if snapshot is None:
            return

        prefix = "discord_guild_inbox_"
        age = GaugeMetricFamily(
            prefix + "oldest_ready_age_seconds",
            "Time since enqueue of the oldest eligible group head at last snapshot",
            labels=["subscription"],
        )

        for subscription, oldest in (
            ("command", snapshot.command),
            ("evidence", snapshot.evidence),
        ):
            if oldest is not None:
                seconds = (snapshot.measured_at - oldest).total_seconds()
                age.add_metric([subscription], max(0, seconds))

        yield age
        yield GaugeMetricFamily(
            prefix + "backlog_snapshot_timestamp_seconds",
            "Database time of last successful Inbox snapshot",
            value=snapshot.measured_at.timestamp(),
        )
