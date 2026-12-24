import asyncio
from unittest.mock import patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.config import load_process_config
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.event_store.notifications import ReviewNotifications
from src.infra.adapters.taskiq.broker import TaskiqKafkaBroker
from src.infra.adapters.taskiq.settings import SignalSenderSettings
from src.infra.db.session import ReadSession, WriteSession


@pytest.mark.parametrize("path", ["config/config.toml", "config/docker.toml"])
def test_commands_config_isolation(path: str) -> None:
    config = load_process_config("commands", path)

    assert config.sender == SignalSenderSettings(
        interval_ms=1000, shutdown_timeout_seconds=5
    )
    assert config.cockroach is not None
    assert config.taskiq is not None
    assert (
        config.worker is config.scheduler is config.metrics is config.exporter is None
    )
    assert load_process_config("worker", path).sender is None
    assert load_process_config("scheduler", path).sender is None
    assert load_process_config("exporter", path).sender is None


async def test_only_commands_share_sender_across_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    with (
        patch.object(TaskiqKafkaBroker, "startup") as startup,
        patch.object(TaskiqKafkaBroker, "shutdown") as shutdown,
    ):
        async with create_container(process="worker") as worker, worker() as request:
            session = await request.get(AsyncSession)
            assert ReviewNotifications not in session.info

        shutdown.assert_not_awaited()

        async with create_container(process="commands") as app:
            async with app() as request:
                reader = await request.get(ReadSession)
                assert ReviewNotifications not in reader.info

                first = await request.get(WriteSession)
                assert first is await request.get(AsyncSession)
                notifications = await request.get(ReviewNotifications)
                assert ReviewNotifications in first.info

            async with app() as request:
                second = await request.get(AsyncSession)
                assert first is not second
                assert ReviewNotifications in second.info
                assert await request.get(ReviewNotifications) is notifications

            await asyncio.sleep(0)
            startup.assert_not_awaited()
            shutdown.assert_not_awaited()

        shutdown.assert_awaited_once()
