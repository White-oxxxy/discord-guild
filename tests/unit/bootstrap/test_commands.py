import asyncio
from collections.abc import Awaitable
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from prometheus_client import CollectorRegistry
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxScanOutcome,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.processors.barriers import BarrierReconciler
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import (
    InboxCircuitBreaker,
    ResilientInboxProcessor,
)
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
        patch.object(BarrierReconciler, "process_page", return_value=None),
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
        patch.object(BarrierReconciler, "process_page", return_value=None),
        patch.object(
            InboxProcessor, "process_next", autospec=True, side_effect=command
        ),
        patch.object(EvidenceInboxProcessor, "process_next", return_value=None),
    ):
        async with asyncio.timeout(3), create_container(process="commands") as app:
            await InboxRunner(app=app, settings=settings).run(stop)

    assert len(seen) == 2
    assert seen[0] is not seen[1]


@pytest.mark.parametrize(
    ("outcome", "label"),
    [
        (None, "empty"),
        (InboxScanOutcome.CLAIM_TIMEOUT, "claim_timeout"),
        (InboxScanOutcome.BUDGET_EXHAUSTED, "budget_exhausted"),
        (MessageStatus.PROCESSED, "processed"),
        (MessageStatus.FAILED, "failed"),
        (DeferralOutcome.SAVED, "deferred"),
        (DeferralOutcome.SKIPPED, "skipped"),
        (DeferralOutcome.STALE, "stale"),
    ],
)
async def test_shared_inbox_breaker_closes_after_successful_probe(
    monkeypatch: pytest.MonkeyPatch,
    outcome: MessageStatus | DeferralOutcome | InboxScanOutcome | None,
    label: str,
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
                EvidenceInboxProcessor, "process_with_recovery", return_value=outcome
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
                assert await evidence.process_next(delay_ms=100) is outcome
                assert breaker.probes == 1
                poll.assert_awaited_once()
                assert breaker.state == CircuitState.CLOSED

    for name in metrics[processor.subscription].polls:
        assert registry.get_sample_value(
            "discord_guild_inbox_polls_total",
            {"subscription": "evidence", "outcome": name},
        ) == int(name in ("circuit_skipped", label))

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


@pytest.mark.parametrize(
    ("result", "delay"),
    [
        (CircuitBreakerSkipped(retry_after_seconds=60), 60),
        (InboxScanOutcome.CLAIM_TIMEOUT, 0.05),
        (InboxScanOutcome.BUDGET_EXHAUSTED, 0.05),
        (None, 0.5),
    ],
)
async def test_stop_interrupts_listener_wait(
    monkeypatch: pytest.MonkeyPatch,
    result: CircuitBreakerSkipped | InboxScanOutcome | None,
    delay: float,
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

        with (
            patch.object(BarrierReconciler, "process_page", return_value=None),
            patch.object(
                ResilientInboxProcessor, "process_next", return_value=result
            ) as poll,
            patch("src.bootstrap.commands.asyncio.wait_for", wait),
        ):
            async with asyncio.timeout(3), asyncio.TaskGroup() as group:
                group.create_task(InboxRunner(app=app, settings=settings).run(stop))
                await waiting.wait()
                stop.set()

        assert delays == [delay, delay]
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


async def test_runner_continues_after_each_deferral_in_a_fresh_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    stop = asyncio.Event()
    seen: list[InboxProcessor] = []
    results = iter(DeferralOutcome)

    async def poll(
        processor: InboxProcessor, *, delay_ms: int
    ) -> DeferralOutcome | None:
        seen.append(processor)
        result = next(results, None)

        if result is None:
            stop.set()

        return result

    settings = InboxSettings(
        idle_interval_ms=30000, error_interval_ms=30000, shutdown_timeout_seconds=1
    )

    with patch.object(
        InboxProcessor, "process_with_recovery", autospec=True, side_effect=poll
    ):
        async with asyncio.timeout(3), create_container(process="commands") as app:
            runner = InboxRunner(app=app, settings=settings)
            await runner._listen(ResilientInboxProcessor[InboxProcessor], stop)

    assert len({id(processor) for processor in seen}) == len(DeferralOutcome) + 1


@pytest.mark.parametrize(
    "error",
    [
        PoolTimeoutError(),
        TimeoutError(),
        DBAPIError(None, None, Mock(sqlstate="40001")),
        DBAPIError(None, None, Mock(sqlstate="40003")),
    ],
)
async def test_neutral_error_releases_probe_without_counting_an_outage(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    async with create_container(process="commands") as app, app() as request:
        handler = await request.get(ResilientInboxProcessor[InboxProcessor])
        breaker = handler._breaker

        with (
            patch(
                "src.infra.adapters.circuit_breaker.breaker.monotonic", return_value=0
            ) as clock,
            patch.object(handler._processor, "process_next", side_effect=error) as poll,
        ):
            for _ in range(breaker.settings.failure_threshold):
                with pytest.raises(type(error)):
                    await handler.process_next(delay_ms=2000)

            assert breaker.state is CircuitState.CLOSED

            poll.side_effect = ConnectionRefusedError()
            for _ in range(breaker.settings.failure_threshold):
                with pytest.raises(ConnectionRefusedError):
                    await handler.process_next(delay_ms=2000)

            assert breaker.state is CircuitState.OPEN
            clock.return_value = breaker.settings.max_delay_seconds
            poll.side_effect = error

            with pytest.raises(type(error)):
                await handler.process_next(delay_ms=2000)

            assert breaker.state is CircuitState.OPEN
            assert breaker.probes == 1
            assert breaker.openings == 1
            assert await handler.process_next(delay_ms=2000) == CircuitBreakerSkipped(
                retry_after_seconds=breaker.settings.initial_delay_seconds
            )
