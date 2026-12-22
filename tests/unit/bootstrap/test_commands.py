import asyncio
from collections.abc import Awaitable
from pathlib import Path
from unittest.mock import patch

import pytest
from prometheus_client import CollectorRegistry

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import (
    InboxCircuitBreaker,
    ResilientInboxProcessor,
)
from src.infra.adapters.inbox_outbox.settings import InboxSettings
from src.infra.adapters.metrics.inbox import create_inbox_metrics
from src.infra.config_loader import load_config
from src.infra.exception import ConfigError


@pytest.mark.parametrize(
    "field", ["idle_interval_ms", "error_interval_ms", "shutdown_timeout_seconds"]
)
def test_invalid_inbox_settings(field: str, config_path: Path) -> None:
    config = Path("config/config.toml").read_text()
    lines = [
        f"{field} = 0" if line.startswith(f"{field} =") else line
        for line in config.splitlines()
    ]
    config_path.write_text("\n".join(lines))

    with pytest.raises(ConfigError, match=f"inbox.{field}"):
        load_config(InboxSettings, "inbox", config_path)


@pytest.mark.parametrize("timeout", [False, True])
async def test_stop_waits_for_current_delivery_and_wakes_idle_listener(
    monkeypatch: pytest.MonkeyPatch, timeout: bool
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    stop = asyncio.Event()
    entered = asyncio.Event()
    idle = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    async def command() -> MessageStatus:
        entered.set()
        await release.wait()
        finished.set()

        return MessageStatus.PROCESSED

    async def evidence() -> None:
        idle.set()

    settings = InboxSettings(
        idle_interval_ms=30000, error_interval_ms=30000, shutdown_timeout_seconds=1
    )

    with (
        patch.object(InboxProcessor, "process_next", side_effect=command) as handle,
        patch.object(
            EvidenceInboxProcessor, "process_next", side_effect=evidence
        ) as check,
    ):
        async with (
            asyncio.timeout(3),
            create_container(process="commands") as app,
            asyncio.TaskGroup() as group,
        ):
            runner = InboxRunner(app=app, settings=settings)
            running = group.create_task(runner.run(stop))
            await entered.wait()
            await idle.wait()
            stop.set()
            await asyncio.sleep(0)
            assert not running.done()

            if not timeout:
                release.set()

        assert finished.is_set() is not timeout
        handle.assert_awaited_once()
        check.assert_awaited_once()


async def test_delivery_error_retries_in_fresh_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    stop = asyncio.Event()
    seen: list[InboxProcessor] = []

    async def command(processor: InboxProcessor) -> None:
        seen.append(processor)

        if len(seen) == 1:
            raise ConnectionError

        stop.set()

    settings = InboxSettings(
        idle_interval_ms=30000, error_interval_ms=10, shutdown_timeout_seconds=1
    )

    with (
        patch.object(
            InboxProcessor, "process_next", autospec=True, side_effect=command
        ),
        patch.object(EvidenceInboxProcessor, "process_next", return_value=None),
    ):
        async with asyncio.timeout(3), create_container(process="commands") as app:
            await InboxRunner(app=app, settings=settings).run(stop)

    assert len(seen) == 2
    assert seen[0] is not seen[1]


async def test_shared_inbox_breaker_distinguishes_empty_poll_and_skip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    registry = CollectorRegistry()
    metrics = create_inbox_metrics(registry)

    async with create_container(process="commands") as app:
        breaker = await app.get(InboxCircuitBreaker)

        with (
            patch(
                "src.infra.adapters.circuit_breaker.breaker.monotonic", return_value=0
            ) as clock,
            patch.object(
                InboxProcessor, "process_next", side_effect=ConnectionRefusedError()
            ),
            patch.object(
                EvidenceInboxProcessor, "process_next", return_value=None
            ) as poll,
        ):
            for _ in range(breaker.settings.failure_threshold):
                async with app() as request:
                    command = await request.get(ResilientInboxProcessor[InboxProcessor])

                    assert command._breaker is breaker

                    with pytest.raises(ConnectionRefusedError):
                        await command.process_next(delay_ms=100)

            async with app() as request:
                evidence = await request.get(
                    ResilientInboxProcessor[EvidenceInboxProcessor]
                )
                assert evidence._breaker is breaker
                processor = evidence._processor
                processor.selector.buffer.metrics = metrics[processor.subscription]

                result = await evidence.process_next(delay_ms=100)
                assert isinstance(result, CircuitBreakerSkipped)
                assert result.retry_after_seconds > 0
                poll.assert_not_awaited()

                clock.return_value = result.retry_after_seconds
                assert await evidence.process_next(delay_ms=100) is None
                poll.assert_awaited_once()
                assert breaker.state == CircuitState.CLOSED

    metric = "discord_guild_inbox_circuit_skipped_total"
    assert registry.get_sample_value(metric, {"subscription": "evidence"}) == 1
    assert registry.get_sample_value(metric, {"subscription": "command"}) == 0


@pytest.mark.parametrize("path", ["config/config.toml", "config/docker.toml"])
def test_inbox_breaker_config(path: str) -> None:
    settings = load_config(InboxSettings, "inbox", path)
    assert settings.circuit_breaker.failure_threshold == 2
    assert settings.circuit_breaker.initial_delay_seconds == 2
    assert settings.circuit_breaker.max_delay_seconds == 4
    assert settings.circuit_breaker.jitter_ratio == 0.4


async def test_stop_interrupts_open_circuit_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    stop = asyncio.Event()
    waiting = asyncio.Event()
    delays: list[float] = []
    wait_for = asyncio.wait_for

    async def wait(operation: Awaitable[bool], timeout: float) -> bool:
        delays.append(timeout)

        if len(delays) == 2:
            waiting.set()

        return await wait_for(operation, timeout)

    async with create_container(process="commands") as app:
        settings = await app.get(InboxSettings)
        skipped = CircuitBreakerSkipped(retry_after_seconds=60)

        with (
            patch.object(
                ResilientInboxProcessor, "process_next", return_value=skipped
            ) as poll,
            patch("src.bootstrap.commands.asyncio.wait_for", wait),
        ):
            async with asyncio.timeout(3), asyncio.TaskGroup() as group:
                group.create_task(InboxRunner(app=app, settings=settings).run(stop))
                await waiting.wait()
                stop.set()

        assert delays == [60, 60]
        assert poll.await_count == 2


def test_partial_inbox_breaker_settings(config_path: Path) -> None:
    config = """
[inbox]
idle_interval_ms = 500
error_interval_ms = 2000
shutdown_timeout_seconds = 30

[inbox.circuit_breaker]
failure_threshold = """
    config_path.write_text(config + "5")
    settings = load_config(InboxSettings, "inbox", config_path)
    assert settings.circuit_breaker.failure_threshold == 5
    assert settings.circuit_breaker.max_delay_seconds == 4

    config_path.write_text(config + "0")
    with pytest.raises(ConfigError, match="circuit_breaker.failure_threshold"):
        load_config(InboxSettings, "inbox", config_path)
