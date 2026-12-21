import asyncio
from pathlib import Path
from unittest.mock import patch

import pytest
from prometheus_client import CollectorRegistry, generate_latest

from src.infra.adapters.circuit_breaker.breaker import CircuitBreaker
from src.infra.adapters.circuit_breaker.settings import CircuitBreakerSettings
from src.infra.adapters.event_store.metrics import (
    ReviewMetrics,
)
from src.infra.adapters.metrics import factory
from src.infra.adapters.metrics.collector import ReviewMetricsCollector
from src.infra.adapters.metrics.exception import MetricsSnapshotUnavailableException
from src.infra.adapters.metrics.factory import MetricsServerFactory
from src.infra.adapters.metrics.settings import MetricsSettings
from src.infra.config_loader import load_config
from src.infra.db.availability import is_database_unavailable
from src.infra.db.models.member_reassessment import ReassessmentJobStatus
from src.infra.exception import ConfigError


@pytest.mark.parametrize(
    "setting",
    [
        'host = ""',
        'host = "http://localhost"',
        "port = 0",
        "port = 65536",
        "port = true",
        "enabled = 1",
        "snapshot_timeout_seconds = 0.0",
        "snapshot_timeout_seconds = nan",
        "snapshot_timeout_seconds = inf",
        "unknown = true",
    ],
)
def test_invalid_metrics_settings(tmp_path: Path, setting: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(f"[metrics]\n{setting}\n")

    with pytest.raises(ConfigError):
        load_config(MetricsSettings, "metrics", path)


def test_metrics_settings(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('[metrics]\nenabled = true\nhost = "0.0.0.0"\n')

    assert load_config(MetricsSettings, "metrics", path) == MetricsSettings(
        enabled=True, host="0.0.0.0"
    )


def make_breaker() -> CircuitBreaker:
    return CircuitBreaker(
        settings=CircuitBreakerSettings(failure_threshold=1, jitter_ratio=0),
        is_unavailable=is_database_unavailable,
    )


def test_disabled_export_does_not_bind() -> None:
    server_factory = MetricsServerFactory(
        _settings=MetricsSettings(), _metrics=ReviewMetrics(), _breaker=make_breaker()
    )

    with patch.object(factory, "start_http_server") as start:
        assert server_factory.create() is None

        start.assert_not_called()


async def test_review_series_and_labels() -> None:
    metrics = ReviewMetrics()
    breaker = make_breaker()
    collector = ReviewMetricsCollector(
        _metrics=metrics, _breaker=breaker, _loop=asyncio.get_running_loop(), _timeout=2
    )
    registry = CollectorRegistry()
    registry.register(collector)

    families = list(registry.collect())
    assert len(families) == 12
    assert sum(len(f.samples) for f in families) == 29

    queue = metrics.queues["reassessment"]
    queue.signals_skipped["untrusted"] = 100
    queue.signals_skipped["expired"] = 3
    queue.outcomes[ReassessmentJobStatus.MANUAL] = 4
    queue.processing_failures = 5
    queue.resolution_failures = 6
    queue.signals_received = 7
    queue.optimistic_retries = 8
    queue.polls_without_job = 9

    for item in metrics.queues.values():
        item.last_signal_age_seconds = 0
        item.last_successful_poll_timestamp = 100

    assert b"untrusted" not in generate_latest(registry)
    assert sum(len(f.samples) for f in registry.collect()) == 33

    expected = {
        "signals_received_total": 7,
        "processing_failures_total": 5,
        "resolution_failures_total": 6,
        "optimistic_retries_total": 8,
        "polls_without_job_total": 9,
        "last_signal_age_seconds": 0,
        "last_successful_poll_timestamp_seconds": 100,
    }

    for suffix, value in expected.items():
        name = "discord_guild_review_" + suffix
        assert registry.get_sample_value(name, {"queue": "reassessment"}) == value

    assert (
        registry.get_sample_value(
            "discord_guild_review_signals_skipped_total",
            {"queue": "reassessment", "reason": "expired"},
        )
        == 3
    )
    assert (
        registry.get_sample_value(
            "discord_guild_review_outcomes_total",
            {"queue": "reassessment", "status": "manual"},
        )
        == 4
    )

    queue.last_signal_age_seconds = None
    assert (
        registry.get_sample_value(
            "discord_guild_review_last_signal_age_seconds", {"queue": "reassessment"}
        )
        is None
    )


async def test_scrape_keeps_one_snapshot() -> None:
    metrics = ReviewMetrics()
    breaker = make_breaker()
    collector = ReviewMetricsCollector(
        _metrics=metrics, _breaker=breaker, _loop=asyncio.get_running_loop(), _timeout=2
    )
    current = collector.collect()
    next(current)
    metrics.queues["reevaluation"].signals_skipped["invalid"] += 1

    async def fail() -> None:
        raise ConnectionError

    with pytest.raises(ConnectionError):
        await breaker.run(fail)

    previous = [s for f in current for s in f.samples]
    assert sum(s.value for s in previous if s.name.endswith("skipped_total")) == 0
    assert [s.labels["state"] for s in previous if s.value] == ["closed"]

    updated = [s for f in collector.collect() for s in f.samples]
    assert sum(s.value for s in updated if s.name.endswith("skipped_total")) == 1
    assert [s.labels["state"] for s in updated if s.value and "state" in s.labels] == [
        "open"
    ]
    assert sum(s.value for s in updated if s.name.endswith("openings_total")) == 1


async def test_snapshot_error_reaches_scrape_thread() -> None:
    collector = ReviewMetricsCollector(
        _metrics=ReviewMetrics(),
        _breaker=make_breaker(),
        _loop=asyncio.get_running_loop(),
        _timeout=2,
    )
    failure = ValueError("Invalid snapshot")

    with (
        patch.object(ReviewMetricsCollector, "_snapshot", side_effect=failure),
        pytest.raises(ValueError) as error,
    ):
        await asyncio.to_thread(list, collector.collect())

    assert error.value is failure


async def test_snapshot_timeout_and_closed_loop() -> None:
    loop = asyncio.new_event_loop()
    collector = ReviewMetricsCollector(
        _metrics=ReviewMetrics(), _breaker=make_breaker(), _loop=loop, _timeout=0.01
    )
    errors: list[object] = []
    loop.set_exception_handler(lambda _, context: errors.append(context))

    try:
        with pytest.raises(MetricsSnapshotUnavailableException):
            await asyncio.to_thread(list, collector.collect())

        await asyncio.to_thread(loop.run_until_complete, asyncio.sleep(0))
        assert not errors

    finally:
        loop.close()

    with pytest.raises(MetricsSnapshotUnavailableException):
        await asyncio.to_thread(list, collector.collect())
