from dataclasses import dataclass
from datetime import datetime

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.policies.coverage import HistoryCoveragePolicy


@dataclass(
    slots=True,
    kw_only=True,
)
class HistoryCoverageCheck:
    _positions: DirectoryPositionReader

    async def covers(
        self,
        coverage: GuildHistoryCoverageAggregate,
        *,
        start_at: datetime,
        end_at: datetime,
    ) -> bool:
        if coverage.key is None:
            return False

        position = await self._positions.applied_position(coverage.key.guild_id.value)

        return HistoryCoveragePolicy.covers(
            coverage,
            start_at=start_at,
            end_at=end_at,
            applied_position=position,
        )
