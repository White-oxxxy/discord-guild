from unittest.mock import patch

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.circuit_breaker.breaker import (
    CircuitBreaker,
    CircuitBreakerSkipped,
)
from src.infra.adapters.circuit_breaker.settings import CircuitBreakerSettings
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.db.availability import is_database_unavailable


async def test_disconnect_and_probe(migration_engine: AsyncEngine) -> None:
    settings = CircuitBreakerSettings(failure_threshold=1, jitter_ratio=0.0)
    breaker = CircuitBreaker(settings=settings, is_unavailable=is_database_unavailable)
    calls = 0

    async def poll() -> int:
        nonlocal calls
        calls += 1

        async with migration_engine.connect() as connection:
            if calls == 1:
                raw = await connection.get_raw_connection()
                assert raw.driver_connection is not None
                raw.driver_connection.terminate()

            return await connection.scalar(text("SELECT 1"))

    with patch(
        "src.infra.adapters.circuit_breaker.breaker.monotonic", return_value=0
    ) as clock:
        with pytest.raises(DBAPIError):
            await breaker.run(poll)

        assert breaker.state is CircuitState.OPEN
        assert isinstance(await breaker.run(poll), CircuitBreakerSkipped)
        assert calls == 1

        clock.return_value = settings.initial_delay_seconds
        assert await breaker.run(poll) == 1
        assert breaker.state is CircuitState.CLOSED
        assert calls == 2


async def test_serialization_failure_keeps_circuit_closed(
    migration_engine: AsyncEngine,
) -> None:
    settings = CircuitBreakerSettings(failure_threshold=1)
    breaker = CircuitBreaker(settings=settings, is_unavailable=is_database_unavailable)

    async def conflict() -> None:
        async with migration_engine.begin() as connection:
            await connection.execute(text("SELECT 1"))
            await connection.execute(
                text("SELECT crdb_internal.force_retry('5s'::INTERVAL)")
            )

    with pytest.raises(DBAPIError) as raised:
        await breaker.run(conflict)

    assert getattr(raised.value.orig, "sqlstate", None) == "40001"
    assert breaker.state is CircuitState.CLOSED
