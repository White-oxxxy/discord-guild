import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from src.infra.adapters.circuit_breaker.breaker import (
    CircuitBreaker,
    CircuitBreakerSkipped,
)
from src.infra.adapters.circuit_breaker.settings import CircuitBreakerSettings
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.taskiq.settings import WorkerSettings
from src.infra.config_loader import load_config
from src.infra.exception import ConfigError


@pytest.fixture
def breaker() -> CircuitBreaker:
    return CircuitBreaker(
        settings=CircuitBreakerSettings(failure_threshold=2, max_delay_seconds=10),
        is_unavailable=lambda error: isinstance(error, ConnectionError),
    )


async def fail(breaker: CircuitBreaker) -> None:
    error = ConnectionRefusedError()

    with pytest.raises(ConnectionRefusedError) as raised:
        await breaker.run(AsyncMock(side_effect=error))

    assert raised.value is error


async def test_instances_keep_independent_state(breaker: CircuitBreaker) -> None:
    other = CircuitBreaker(
        settings=breaker.settings,
        is_unavailable=breaker.is_unavailable,
    )

    await fail(breaker)
    await fail(other)
    assert breaker.state is other.state is CircuitState.CLOSED

    await fail(breaker)
    assert breaker.state is CircuitState.OPEN
    assert await other.run(AsyncMock(return_value=42)) == 42
    assert breaker.state is CircuitState.OPEN


async def test_backoff_and_recovery(breaker: CircuitBreaker) -> None:
    operation = AsyncMock(return_value=42)

    with (
        patch(
            "src.infra.adapters.circuit_breaker.breaker.monotonic", return_value=0
        ) as clock,
        patch(
            "src.infra.adapters.circuit_breaker.breaker.uniform",
            side_effect=[6, 9, 8, 4],
        ) as jitter,
    ):
        await fail(breaker)
        assert breaker.state is CircuitState.CLOSED
        assert await breaker.run(operation) == 42

        await fail(breaker)
        await fail(breaker)
        assert breaker.state is CircuitState.OPEN
        assert breaker.openings == 1
        assert breaker.probes == 0

        for deadline in (6, 15, 23):
            clock.return_value = deadline - 0.1
            skipped = await breaker.run(operation)
            assert isinstance(skipped, CircuitBreakerSkipped)
            assert skipped.retry_after_seconds == pytest.approx(0.1)
            assert operation.await_count == 1

            clock.return_value = deadline

            if deadline < 23:
                await fail(breaker)

        assert await breaker.run(operation) == 42
        assert breaker.state is CircuitState.CLOSED
        assert breaker.openings == 3
        assert breaker.probes == 3
        await fail(breaker)
        await fail(breaker)

    assert [call.args for call in jitter.call_args_list] == [
        (4, 6),
        (8, 10),
        (8, 10),
        (4, 6),
    ]


@pytest.mark.parametrize("error", [asyncio.CancelledError(), RuntimeError()])
async def test_probe_released_after_interruption(
    breaker: CircuitBreaker, error: BaseException
) -> None:
    with patch(
        "src.infra.adapters.circuit_breaker.breaker.monotonic", return_value=0
    ) as clock:
        await fail(breaker)
        await fail(breaker)
        clock.return_value = 10

        with pytest.raises(type(error)):
            await breaker.run(AsyncMock(side_effect=error))

        assert await breaker.run(AsyncMock()) == CircuitBreakerSkipped(
            retry_after_seconds=5
        )
        clock.return_value = 15
        assert await breaker.run(AsyncMock(return_value=None)) is None
        assert breaker.state is CircuitState.CLOSED


async def test_single_probe_and_stale_success(breaker: CircuitBreaker) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow() -> bool:
        started.set()
        await release.wait()
        return True

    with patch(
        "src.infra.adapters.circuit_breaker.breaker.monotonic", return_value=0
    ) as clock:
        previous = asyncio.create_task(breaker.run(slow))
        await started.wait()
        await fail(breaker)
        await fail(breaker)
        release.set()
        assert await previous
        assert breaker.state is CircuitState.OPEN

        started.clear()
        release.clear()
        clock.return_value = 10
        probe = asyncio.create_task(breaker.run(slow))
        await started.wait()
        assert breaker.state is CircuitState.HALF_OPEN

        other = AsyncMock()
        assert await breaker.run(other) == CircuitBreakerSkipped(retry_after_seconds=5)
        other.assert_not_awaited()
        assert breaker.probes == 1

        release.set()
        assert await probe
        assert breaker.state is CircuitState.CLOSED


@pytest.mark.parametrize(
    "option",
    [
        "failure_threshold = 0",
        "initial_delay_seconds = 0",
        "max_delay_seconds = 4",
        "backoff_multiplier = 0",
        "jitter_ratio = 1.0",
        "jitter_ratio = nan",
    ],
)
def test_invalid_config(config_path: Path, option: str) -> None:
    config_path.write_text(f"""
[worker]
batch_size = 100
batch_timeout_seconds = 10
signal_max_age_seconds = 30
shutdown_timeout_seconds = 30

[worker.circuit_breaker]
{option}
""")
    with pytest.raises(ConfigError, match="circuit_breaker"):
        load_config(WorkerSettings, "worker", config_path)
