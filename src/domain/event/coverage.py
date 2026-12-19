from dataclasses import dataclass

from src.domain.event.history import HistoryDomainEvent
from src.domain.values.coverage.base import CoverageKey, HistoryCheckpoint, HistoryGap


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildHistoryCoverageChangedDomainEvent(HistoryDomainEvent):
    event_name = "guild.history.coverage_changed"

    key: CoverageKey
    checkpoint: HistoryCheckpoint
    gap: HistoryGap | None = None
