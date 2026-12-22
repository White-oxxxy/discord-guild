import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from prometheus_client import CollectorRegistry
from sqlalchemy.exc import SQLAlchemyError

from src.infra.adapters.metrics.backlog import (
    BacklogMetrics,
    BacklogReader,
    BacklogSnapshot,
    QueueBacklog,
)
from src.infra.adapters.metrics.backlog_collector import BacklogCollector
from src.infra.adapters.metrics.inbox_backlog import (
    InboxBacklogReader,
    InboxBacklogSnapshot,
)
from src.infra.adapters.metrics.sampler import BacklogSampler
from src.infra.adapters.metrics.settings import ExporterSettings
from src.infra.config_loader import load_config
from src.infra.exception import ConfigError


async def test_backlog_keeps_last_success() -> None:
    metrics = BacklogMetrics()
    reader = AsyncMock(spec=BacklogReader)
    sampler = BacklogSampler(
        _reader=reader,
        _inbox=AsyncMock(spec=InboxBacklogReader),
        _metrics=metrics,
        _settings=ExporterSettings(backlog_timeout_seconds=0.01),
    )
    first = BacklogSnapshot(measured_at=datetime.now(UTC), queues=())
    reader.read.return_value = first
    await sampler.refresh()
    assert metrics.backlog is first

    reader.read.side_effect = SQLAlchemyError()
    await sampler.refresh()
    assert metrics.backlog is first

    reader.read.side_effect = asyncio.Event().wait
    await sampler.refresh()
    assert metrics.backlog is first

    second = BacklogSnapshot(measured_at=datetime.now(UTC), queues=())
    reader.read.side_effect = None
    reader.read.return_value = second
    await sampler.refresh()
    assert metrics.backlog is second


async def test_backlog_cancellation_preserves_snapshot() -> None:
    metrics = BacklogMetrics()
    previous = BacklogSnapshot(measured_at=datetime.now(UTC), queues=())
    metrics.backlog = previous
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def read() -> BacklogSnapshot:
        started.set()

        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

        return BacklogSnapshot(measured_at=datetime.now(UTC), queues=())

    reader = AsyncMock(spec=BacklogReader)
    reader.read.side_effect = read
    sampler = BacklogSampler(
        _reader=reader,
        _inbox=AsyncMock(spec=InboxBacklogReader),
        _metrics=metrics,
        _settings=ExporterSettings(),
    )
    task = asyncio.create_task(sampler.run())
    await asyncio.wait_for(started.wait(), timeout=1)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert stopped.is_set()
    assert metrics.backlog is previous
    reader.read.assert_awaited_once()


@pytest.mark.parametrize(
    "setting",
    [
        'host = ""',
        "port = 0",
        "backlog_timeout_seconds = 0.0",
        "backlog_timeout_seconds = inf",
        "backlog_interval_seconds = -1.0",
        "backlog_interval_seconds = nan",
    ],
)
def test_invalid_exporter_settings(tmp_path: Path, setting: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(f"[exporter]\n{setting}\n")

    with pytest.raises(ConfigError):
        load_config(ExporterSettings, "exporter", path)


def test_backlog_snapshot_series() -> None:
    metrics = BacklogMetrics()
    registry = CollectorRegistry()
    registry.register(BacklogCollector(_metrics=metrics))
    prefix = "discord_guild_review_"
    timestamp = prefix + "backlog_snapshot_timestamp_seconds"
    age = prefix + "oldest_ready_age_seconds"
    assert registry.get_sample_value(timestamp) is None

    measured = datetime.now(UTC)
    metrics.backlog = BacklogSnapshot(
        measured_at=measured,
        queues=(
            QueueBacklog(
                queue="reassessment",
                ready=2,
                delayed=3,
                manual=4,
                failed=5,
                oldest_ready_at=measured - timedelta(seconds=71),
            ),
            QueueBacklog(
                queue="reevaluation",
                ready=0,
                delayed=1,
                manual=0,
                failed=0,
                oldest_ready_at=None,
            ),
        ),
    )
    assert registry.get_sample_value(timestamp) == measured.timestamp()
    assert registry.get_sample_value(age, {"queue": "reassessment"}) == 71
    assert registry.get_sample_value(age, {"queue": "reevaluation"}) is None

    for state, count in (("ready", 2), ("delayed", 3), ("manual", 4), ("failed", 5)):
        assert (
            registry.get_sample_value(
                prefix + "jobs", {"queue": "reassessment", "state": state}
            )
            == count
        )

    assert (
        registry.get_sample_value(
            prefix + "jobs", {"queue": "reevaluation", "state": "ready"}
        )
        == 0
    )


async def test_inbox_and_review_snapshots_refresh_independently(
    caplog: pytest.LogCaptureFixture,
) -> None:
    metrics = BacklogMetrics()
    registry = CollectorRegistry()
    registry.register(BacklogCollector(_metrics=metrics))
    review = AsyncMock(spec=BacklogReader)
    inbox = AsyncMock(spec=InboxBacklogReader)
    sampler = BacklogSampler(
        _reader=review, _inbox=inbox, _metrics=metrics, _settings=ExporterSettings()
    )
    now = datetime.now(UTC)
    age = "discord_guild_inbox_oldest_ready_age_seconds"
    timestamp = "discord_guild_inbox_backlog_snapshot_timestamp_seconds"
    command = {"subscription": "command"}
    evidence = {"subscription": "evidence"}
    assert registry.get_sample_value(timestamp) is None

    review.read.side_effect = SQLAlchemyError()
    inbox.read.return_value = InboxBacklogSnapshot(
        measured_at=now, command=now - timedelta(seconds=42), evidence=None
    )
    await sampler.refresh()

    assert metrics.backlog is None
    assert registry.get_sample_value(timestamp) == now.timestamp()
    assert registry.get_sample_value(age, command) == 42
    assert registry.get_sample_value(age, evidence) is None

    review.read.side_effect = None
    review.read.return_value = BacklogSnapshot(measured_at=now, queues=())
    inbox.read.side_effect = TimeoutError()
    await sampler.refresh()

    assert [
        (vars(record)["operation"], vars(record)["error_code"])
        for record in caplog.records
        if record.name == BacklogSampler.__module__
    ] == [("review.backlog", "unknown"), ("inbox.backlog", "query_timeout")]
    assert metrics.backlog is review.read.return_value
    assert registry.get_sample_value(timestamp) == now.timestamp()
    assert registry.get_sample_value(age, command) == 42
    inbox.read.assert_awaited()

    inbox.read.side_effect = None
    inbox.read.return_value = InboxBacklogSnapshot(
        measured_at=now + timedelta(seconds=30), command=None, evidence=now
    )
    await sampler.refresh()

    assert registry.get_sample_value(age, command) is None
    assert registry.get_sample_value(age, evidence) == 30
    assert inbox.read.await_count == 3
