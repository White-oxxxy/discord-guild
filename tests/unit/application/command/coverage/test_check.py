from dataclasses import replace
from unittest.mock import AsyncMock

import pytest

from src.application.command.coverage.check import HistoryCoverageCheck
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent


@pytest.mark.parametrize(
    ("version", "position", "confirmed", "covered"),
    [
        (None, 42, None, False),
        (None, 42, 0, True),
        (1, 0, None, False),
        (1, 0, 0, True),
        (1, 42, None, False),
        (1, 42, 41, False),
        (1, 42, 42, True),
    ],
)
async def test_history_confirmation_uses_only_the_confirmed_position(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    version: int | None,
    position: int,
    confirmed: int | None,
    covered: bool,
) -> None:
    positions = AsyncMock(spec=DirectoryPositionReader)
    positions.confirmed_position.return_value = confirmed
    check = HistoryCoverageCheck(_positions=positions)
    checkpoint = replace(
        coverage_event.checkpoint, collector_version=version, stream_position=position
    )
    coverage.observe(replace(coverage_event, checkpoint=checkpoint))

    result = await check.covers(
        coverage,
        start_at=checkpoint.tracking_started_at,
        end_at=checkpoint.checked_through_at,
    )

    assert result is covered
    positions.confirmed_position.assert_awaited_once_with(
        coverage_event.key.guild_id.value
    )
    positions.applied_position.assert_not_awaited()
