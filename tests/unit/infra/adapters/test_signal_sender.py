import asyncio
from pathlib import Path
from unittest.mock import patch

import pytest
from taskiq import BrokerMessage

from src.infra.adapters.event_store.notifications import ReviewNotifications
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.sender import ReviewSignalSender
from src.infra.adapters.taskiq.settings import SignalSenderSettings, TaskiqKafkaSettings
from src.infra.config_loader import load_config
from src.infra.exception import ConfigError


@pytest.mark.parametrize(("interval", "timeout"), [(0, 1), (1000, -1), (1000, 5)])
def test_signal_sender_config(tmp_path: Path, interval: int, timeout: int) -> None:
    path = tmp_path / "config.toml"
    path.write_text(
        f"[sender]\ninterval_ms = {interval}\nshutdown_timeout_seconds = {timeout}\n"
    )

    if interval < 1 or timeout < 1:
        with pytest.raises(ConfigError, match="sender"):
            load_config(SignalSenderSettings, "sender", path)
        return

    assert load_config(SignalSenderSettings, "sender", path) == SignalSenderSettings(
        interval_ms=interval, shutdown_timeout_seconds=timeout
    )


@pytest.fixture
def kafka_settings() -> TaskiqKafkaSettings:
    return TaskiqKafkaSettings(
        security_protocol="PLAINTEXT",
        bootstrap_servers=("localhost:9092",),
        client_id="writer",
        group_id="test",
        reassessment_topic="first",
        reevaluation_topic="second",
    )


async def test_coalesces_during_send_and_keeps_queues_independent(
    kafka_settings: TaskiqKafkaSettings,
) -> None:
    broker = TaskiqKafkaBrokerFactory(_settings=kafka_settings).create()
    notifications = ReviewNotifications()
    sender = ReviewSignalSender(
        _broker=broker,
        _kafka=kafka_settings,
        _notifications=notifications,
        _settings=SignalSenderSettings(interval_ms=50, shutdown_timeout_seconds=1),
    )
    messages = asyncio.Queue[BrokerMessage]()
    release = asyncio.Event()
    ready = notifications.ready["reassessment"]

    async def send(message: BrokerMessage) -> None:
        messages.put_nowait(message)

        if message.task_name == "guild.reassessment":
            await release.wait()

    with (
        patch.object(broker, "startup"),
        patch.object(broker, "shutdown") as shutdown,
        patch.object(broker, "kick", side_effect=send) as kick,
    ):
        async with asyncio.timeout(3), asyncio.TaskGroup() as group:
            run = group.create_task(sender.run())

            for _ in range(100):
                ready.set()

            first = await messages.get()
            assert first.labels["kafka_topic"] == "first"

            for _ in range(100):
                ready.set()

            notifications.ready["reevaluation"].set()
            other = await messages.get()
            assert other.labels["kafka_topic"] == "second"
            assert other.task_name == "guild.reevaluation"

            loop = asyncio.get_running_loop()
            start = loop.time()
            release.set()
            second = await messages.get()

            assert loop.time() - start >= 0.049
            assert second.task_name == first.task_name
            assert second.task_id != first.task_id
            assert second.labels["created_at"] > first.labels["created_at"]
            assert not ready.is_set()
            run.cancel()

        assert kick.await_count == 3
        shutdown.assert_awaited_once()


@pytest.mark.parametrize("fail_start", [False, True])
async def test_failure_waits_for_another_notification(
    kafka_settings: TaskiqKafkaSettings,
    fail_start: bool,
) -> None:
    broker = TaskiqKafkaBrokerFactory(_settings=kafka_settings).create()
    notifications = ReviewNotifications()
    sender = ReviewSignalSender(
        _broker=broker,
        _kafka=kafka_settings,
        _notifications=notifications,
        _settings=SignalSenderSettings(interval_ms=10, shutdown_timeout_seconds=1),
    )
    ready = notifications.ready["reassessment"]
    wait = ready.wait
    waiting = asyncio.Event()
    sent = asyncio.Event()

    async def wait_for_notification() -> bool:
        waiting.set()
        return await wait()

    async def send(_message: BrokerMessage) -> None:
        if not fail_start and kick.await_count == 1:
            raise ConnectionError

        sent.set()

    with (
        patch.object(ready, "wait", wait_for_notification),
        patch.object(
            broker,
            "startup",
            side_effect=[ConnectionError, None] if fail_start else None,
        ) as startup,
        patch.object(broker, "shutdown"),
        patch.object(broker, "kick", side_effect=send) as kick,
    ):
        async with asyncio.timeout(3), asyncio.TaskGroup() as group:
            run = group.create_task(sender.run())
            await waiting.wait()
            waiting.clear()

            ready.set()
            await waiting.wait()
            startup.assert_awaited_once()
            assert kick.await_count == (0 if fail_start else 1)
            assert not ready.is_set()
            assert not sent.is_set()

            ready.set()
            await sent.wait()
            run.cancel()

        assert startup.await_count == 2
        assert kick.await_count == (1 if fail_start else 2)


async def test_shutdown_limits_wait_for_stalled_producer(
    kafka_settings: TaskiqKafkaSettings, caplog: pytest.LogCaptureFixture
) -> None:
    broker = TaskiqKafkaBrokerFactory(_settings=kafka_settings).create()
    notifications = ReviewNotifications()
    sender = ReviewSignalSender(
        _broker=broker,
        _kafka=kafka_settings,
        _notifications=notifications,
        _settings=SignalSenderSettings(interval_ms=1000, shutdown_timeout_seconds=1),
    )
    started = asyncio.Event()
    stalled = asyncio.Event()

    async def send(_message: BrokerMessage) -> None:
        started.set()
        await stalled.wait()

    with (
        patch.object(broker, "startup"),
        patch.object(broker, "shutdown", side_effect=stalled.wait) as shutdown,
        patch.object(broker, "kick", side_effect=send),
    ):
        async with asyncio.timeout(3), asyncio.TaskGroup() as group:
            run = group.create_task(sender.run())
            notifications.ready["reassessment"].set()
            await started.wait()
            run.cancel()

        shutdown.assert_awaited_once()
        assert "Failed to close review signal producer" in caplog.text
        assert "Failed to send review signal" not in caplog.text
