from dataclasses import dataclass

from src.application.command.observation import HistoryCommand
from src.domain.values.coverage.base import HistoryCheckpoint, HistoryFamily, HistoryGap


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObserveCoverageCommand(HistoryCommand):
    family: HistoryFamily
    checkpoint: HistoryCheckpoint
    gap: HistoryGap | None = None
