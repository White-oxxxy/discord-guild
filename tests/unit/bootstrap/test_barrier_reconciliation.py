import asyncio
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import pytest

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.inbox_outbox.config.settings import (
    BarrierReconciliationSettings,
    InboxSettings,
)
from src.infra.adapters.inbox_outbox.processors.barriers import (
    BarrierReconciler,
    BarrierSignal,
)
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import (
    InboxCircuitBreaker,
    ResilientInboxProcessor,
)
from src.infra.adapters.inbox_outbox.quarantine import BarrierCursor
from src.infra.config_loader import load_config
from src.infra.exception import ConfigError


@pytest.mark.parametrize("path", ["config/config.toml", "config/docker.toml"])
def test_barrier_settings(path: str) -> None:
    settings = load_config(InboxSettings, "inbox", path)
    assert settings.barriers == BarrierReconciliationSettings(
        interval_seconds=10, min_interval_ms=500, page_size=16
    )


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("interval_seconds", 0),
        ("min_interval_ms", 0),
        ("min_interval_ms", 10001),
        ("page_size", 0),
        ("page_size", 65),
    ],
)
def test_invalid_barrier_settings(config_path: Path, name: str, value: int) -> None:
    config_path.write_text(f"""
[inbox]
idle_interval_ms = 500
error_interval_ms = 2000
shutdown_timeout_seconds = 30

[inbox.barriers]
{name} = {value}
""")
    with pytest.raises(ConfigError, match=f"inbox.barriers.{name}"):
        load_config(InboxSettings, "inbox", config_path)


async def test_both_subscriptions_share_one_signal_within_the_app(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    async with create_container(process="commands") as app:
        signal = await app.get(BarrierSignal)

        async with app() as request:
            command = await request.get(InboxProcessor)
            assert command._barrier_signal is signal

        async with app() as request:
            evidence = await request.get(EvidenceInboxProcessor)
            assert evidence._barrier_signal is signal

    async with create_container(process="commands") as other:
        assert await other.get(BarrierSignal) is not signal


async def test_signal_coalesces_during_scan_and_idle_scan_still_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    stop = asyncio.Event()
    calls: list[BarrierCursor | None] = []
    delays: list[float] = []
    next_page = BarrierCursor(after=uuid4(), through=uuid4())

    async with create_container(process="commands") as app:
        signal = await app.get(BarrierSignal)
        settings = await app.get(InboxSettings)
        runner = InboxRunner(app=app, settings=settings)

        async def scan(
            *, cursor: BarrierCursor | None, size: int, stop: asyncio.Event
        ) -> BarrierCursor | None:
            calls.append(cursor)
            assert size == settings.barriers.page_size

            if len(calls) == 1:
                for _ in range(1000):
                    signal.set()
                return next_page

            if len(calls) == 2:
                assert signal.is_set()

            if len(calls) == 3:
                assert not signal.is_set()

            if len(calls) == 4:
                stop.set()

            return None

        async def wait(event: asyncio.Event, delay: float) -> None:
            if not stop.is_set():
                delays.append(delay)
                assert event is (signal if delay == 9.5 else stop)

        with (
            patch.object(BarrierReconciler, "process_page", side_effect=scan),
            patch.object(InboxRunner, "_wait", side_effect=wait),
        ):
            await runner._reconcile(signal, stop)

        assert calls == [None, next_page, None, None]
        assert delays == [0.5, 0.5, 9.5]


async def test_database_outage_cannot_be_bypassed_by_signals(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    stop = asyncio.Event()
    delays: list[float] = []

    async with create_container(process="commands") as app:
        settings = await app.get(InboxSettings)
        runner = InboxRunner(app=app, settings=settings)
        signal = await app.get(BarrierSignal)
        breaker = await app.get(InboxCircuitBreaker)

        async def wait(event: asyncio.Event, delay: float) -> None:
            assert event is stop
            signal.set()
            delays.append(delay)

            if len(delays) == 3:
                stop.set()

        with (
            patch.object(
                BarrierReconciler,
                "process_page",
                side_effect=ConnectionRefusedError("private connection details"),
            ) as scan,
            patch.object(InboxRunner, "_wait", side_effect=wait),
            patch(
                "src.infra.adapters.circuit_breaker.breaker.monotonic", return_value=0
            ),
        ):
            await runner._reconcile(signal, stop)

        assert scan.await_count == 2
        assert delays[:2] == [2, 2]
        assert delays[2] > 0
        assert breaker.state == CircuitState.OPEN
        assert "private" not in caplog.text
        assert [
            getattr(record, "error_type", None)
            for record in caplog.records
            if record.getMessage() == "Inbox barrier reconciliation failed"
        ] == ["ConnectionRefusedError"] * 2


async def test_reconciliation_does_not_retry_programming_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    async with create_container(process="commands") as app:
        settings = await app.get(InboxSettings)
        runner = InboxRunner(app=app, settings=settings)
        signal = await app.get(BarrierSignal)

        with (
            patch.object(
                BarrierReconciler, "process_page", side_effect=TypeError
            ) as scan,
            pytest.raises(TypeError),
        ):
            async with asyncio.timeout(1):
                await runner._reconcile(signal, asyncio.Event())

        scan.assert_awaited_once()


@pytest.mark.parametrize("interrupt", [False, True])
async def test_stop_waits_for_active_reconciliation_and_limits_shutdown(
    monkeypatch: pytest.MonkeyPatch, interrupt: bool
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    stop = asyncio.Event()
    entered = asyncio.Event()
    resume = asyncio.Event()
    completed = asyncio.Event()
    closed = asyncio.Event()

    async def scan(**_: object) -> None:
        entered.set()
        try:
            await resume.wait()
            completed.set()
        finally:
            closed.set()

    async with create_container(process="commands") as app:
        settings = replace(await app.get(InboxSettings), shutdown_timeout_seconds=1)
        runner = InboxRunner(app=app, settings=settings)

        with (
            patch.object(ResilientInboxProcessor, "process_next", return_value=None),
            patch.object(BarrierReconciler, "process_page", side_effect=scan),
        ):
            async with asyncio.timeout(3), asyncio.TaskGroup() as group:
                task = group.create_task(runner.run(stop))
                await entered.wait()
                stop.set()
                await asyncio.sleep(0)
                assert not task.done()

                if not interrupt:
                    resume.set()

        assert completed.is_set() is not interrupt
        assert closed.is_set()
