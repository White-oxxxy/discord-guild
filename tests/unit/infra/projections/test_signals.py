import asyncio
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from sqlalchemy.exc import DBAPIError

from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.config_loader import load_config
from src.infra.db.settings import TransactionRetrySettings
from src.infra.exception import ConfigError
from src.infra.projections.control.exception import InvalidProjectionLimitException
from src.infra.projections.control.settings import ProjectionSignalSettings
from src.infra.projections.control.signals import ProjectionSignalLimiter
from src.infra.projections.control.types import MEMBER_HISTORY_GROUP


@pytest.fixture
def writes() -> MagicMock:
    sessions = MagicMock()
    writer = sessions.begin.return_value.__aenter__.return_value
    writer.scalar = AsyncMock(return_value=1)

    return sessions


@pytest.fixture
def reads() -> MagicMock:
    sessions = MagicMock()
    reader = sessions.return_value.__aenter__.return_value
    reader.scalars = AsyncMock(return_value=["11", "12"])

    return sessions


@pytest.fixture
def limiter(writes: MagicMock, reads: MagicMock) -> ProjectionSignalLimiter:
    return ProjectionSignalLimiter(
        _writes=writes,
        _reads=reads,
        _retry=TransactionRetry(TransactionRetrySettings(initial_delay_ms=0)),
        _settings=ProjectionSignalSettings(interval_ms=1000, max_signals=4),
    )


def test_load_signal_settings_from_own_section(config_path: Path) -> None:
    config_path.write_text("""
[sender]
interval_ms = 5000

[projection_signals]
interval_ms = 1000
max_signals = 4
""")
    settings = load_config(ProjectionSignalSettings, "projection_signals", config_path)

    assert settings == ProjectionSignalSettings(interval_ms=1000, max_signals=4)


@pytest.mark.parametrize(
    ("interval", "limit", "field"),
    [
        ("0", "4", "interval_ms"),
        ("1000", "-1", "max_signals"),
        ("true", "1", "interval_ms"),
    ],
)
def test_reject_invalid_signal_settings(
    config_path: Path, interval: str, limit: str, field: str
) -> None:
    config_path.write_text(f"""
[projection_signals]
interval_ms = {interval}
max_signals = {limit}
""")

    with pytest.raises(ConfigError, match=field):
        load_config(ProjectionSignalSettings, "projection_signals", config_path)


@pytest.mark.parametrize("partitions", [True, 0, -1])
async def test_invalid_partition_count_does_not_consume_a_turn(
    limiter: ProjectionSignalLimiter, writes: MagicMock, partitions: int
) -> None:
    with pytest.raises(InvalidProjectionLimitException):
        await limiter.acquire(MEMBER_HISTORY_GROUP, partitions=partitions)

    writes.begin.assert_not_called()


async def test_failed_commit_restarts_only_the_claim_on_serialization_conflict(
    limiter: ProjectionSignalLimiter, writes: MagicMock, reads: MagicMock
) -> None:
    transaction = writes.begin.return_value
    transaction.__aenter__.return_value.scalar.side_effect = [1, 3]
    transaction.__aexit__.side_effect = [
        DBAPIError(None, None, Mock(sqlstate="40001")),
        False,
    ]

    slots = await limiter.acquire(MEMBER_HISTORY_GROUP, partitions=4)

    assert slots is not None
    assert [signal.partition for signal in slots] == [2, 3]
    assert writes.begin.call_count == 2
    reads.assert_called_once()


async def test_read_retry_does_not_consume_another_turn(
    limiter: ProjectionSignalLimiter, writes: MagicMock, reads: MagicMock
) -> None:
    reader = reads.return_value.__aenter__.return_value
    reader.scalars.side_effect = [
        DBAPIError(None, None, Mock(sqlstate="40001")),
        ["11"],
    ]

    slots = await limiter.acquire(MEMBER_HISTORY_GROUP, partitions=4)

    assert slots is not None
    assert [signal.partition for signal in slots] == [0]
    writes.begin.assert_called_once()
    assert reads.call_count == 2


async def test_ambiguous_commit_never_reads_targets_or_retries(
    limiter: ProjectionSignalLimiter, writes: MagicMock, reads: MagicMock
) -> None:
    error = DBAPIError(None, None, Mock(sqlstate="40003"))
    writes.begin.return_value.__aexit__.side_effect = error

    with pytest.raises(DBAPIError) as raised:
        await limiter.acquire(MEMBER_HISTORY_GROUP, partitions=4)

    assert raised.value is error
    writes.begin.assert_called_once()
    reads.assert_not_called()


async def test_no_retry_after_deadline(
    limiter: ProjectionSignalLimiter, writes: MagicMock, reads: MagicMock
) -> None:
    now = 15.0
    sender = replace(limiter, _clock=lambda: now)

    async def conflict(*_args: object) -> None:
        nonlocal now
        now += 1
        raise DBAPIError(None, None, Mock(sqlstate="40001"))

    writes.begin.return_value.__aexit__.side_effect = conflict

    assert await sender.acquire(MEMBER_HISTORY_GROUP, partitions=4) is None
    writes.begin.assert_called_once()
    reads.assert_not_called()


async def test_blocked_claim_cannot_outlive_the_budget(
    limiter: ProjectionSignalLimiter, writes: MagicMock, reads: MagicMock
) -> None:
    sender = replace(
        limiter, _settings=ProjectionSignalSettings(interval_ms=20, max_signals=4)
    )
    waiting = asyncio.Event()

    async def block(_statement: object) -> None:
        await waiting.wait()

    transaction = writes.begin.return_value
    transaction.__aenter__.return_value.scalar.side_effect = block

    async with asyncio.timeout(2):
        with pytest.raises(TimeoutError):
            await sender.acquire(MEMBER_HISTORY_GROUP, partitions=4)

    transaction.__aexit__.assert_awaited_once()
    reads.assert_not_called()
