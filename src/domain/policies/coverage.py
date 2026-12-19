from datetime import datetime
from typing import TYPE_CHECKING

from src.domain.aggregates.coverage.exception import (
    InvalidHistoryRangeException,
)
from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.validators.values import require_utc

if TYPE_CHECKING:
    from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate


class HistoryCoveragePolicy:
    @staticmethod
    def accepts(
        coverage: GuildHistoryCoverageAggregate,
        event: GuildHistoryCoverageChangedDomainEvent,
    ) -> bool:
        if event.checkpoint != coverage.checkpoint:
            return True

        gap = event.gap

        return gap is not None and gap != coverage.gaps.get(gap.gap_id)

    @staticmethod
    def covers(
        coverage: GuildHistoryCoverageAggregate,
        *,
        start_at: datetime,
        end_at: datetime,
    ) -> bool:
        require_utc(start_at)
        require_utc(end_at)

        if end_at <= start_at:
            raise InvalidHistoryRangeException()

        checkpoint = coverage.checkpoint

        if checkpoint is None or (
            start_at < checkpoint.tracking_started_at
            or end_at > checkpoint.checked_through_at
        ):
            return False

        return not any(
            interval.start_at < end_at
            and (interval.end_at is None or interval.end_at > start_at)
            for gap in coverage.gaps.values()
            for interval in gap.remaining
        )
