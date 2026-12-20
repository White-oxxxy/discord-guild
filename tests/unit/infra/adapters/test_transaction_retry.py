import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy.exc import DBAPIError

from src.infra.adapters.transactional_manager import retry
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerFlushException,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.settings import TransactionRetrySettings


def _database_error(sqlstate: str) -> DBAPIError:
    return DBAPIError(None, None, Mock(sqlstate=sqlstate))


async def test_backoff_uses_jitter_and_caps_delay(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings = TransactionRetrySettings(
        max_attempts=4, initial_delay_ms=10, max_delay_ms=30
    )
    operation = AsyncMock(
        side_effect=[_database_error("40001") for _ in range(3)] + [42]
    )
    jitter = Mock(side_effect=[5, 15, 25])
    sleep = AsyncMock()
    monkeypatch.setattr(retry, "uniform", jitter)
    monkeypatch.setattr(asyncio, "sleep", sleep)

    assert await TransactionRetry(settings).run(operation) == 42
    assert operation.await_count == 4
    assert [call.args for call in jitter.call_args_list] == [(0, 10), (0, 20), (0, 30)]
    assert [call.args for call in sleep.await_args_list] == [
        (0.005,),
        (0.015,),
        (0.025,),
    ]
    assert len(caplog.records) == 3


@pytest.mark.parametrize("attempts", [1, 3])
async def test_retry_limit_preserves_last_error(
    attempts: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = TransactionRetrySettings(max_attempts=attempts)
    errors = [_database_error("40001") for _ in range(attempts)]
    operation = AsyncMock(side_effect=errors)
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)

    with pytest.raises(DBAPIError) as raised:
        await TransactionRetry(settings).run(operation)

    assert raised.value is errors[-1]
    assert operation.await_count == attempts
    assert sleep.await_count == attempts - 1


@pytest.mark.parametrize(
    "error",
    [
        _database_error("23505"),
        _database_error("40003"),
        RuntimeError("40001"),
        asyncio.CancelledError(),
    ],
)
async def test_other_failures_propagate_once(error: BaseException) -> None:
    operation = AsyncMock(side_effect=error)

    with pytest.raises(type(error)) as raised:
        await TransactionRetry().run(operation)

    assert raised.value is error
    assert operation.await_count == 1


async def test_wrapped_serialization_failure_retries() -> None:
    attempts = 0

    async def flush() -> None:
        nonlocal attempts
        attempts += 1

        if attempts == 1:
            raise TransactionalManagerFlushException() from _database_error("40001")

    await TransactionRetry().run(flush)

    assert attempts == 2


async def test_partition_waits_for_same_key_and_releases_on_cancellation() -> None:
    runner = TransactionRetry()
    busy = asyncio.Event()
    entered = asyncio.Event()
    partition = ("member-history", "11")

    async def hold() -> None:
        busy.set()
        await asyncio.Event().wait()

    async def follow() -> None:
        entered.set()

    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        first = tasks.create_task(runner.run(hold, partition=partition))
        await busy.wait()
        tasks.create_task(runner.run(follow, partition=partition))

        await asyncio.sleep(0)
        assert not entered.is_set()

        assert (
            await runner.run(
                AsyncMock(return_value=42), partition=("member-history", "22")
            )
            == 42
        )
        first.cancel()
        await entered.wait()
