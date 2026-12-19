from uuid import UUID

from src.application.command.coverage.observe_coverage.command import (
    ObserveCoverageCommand,
)
from src.application.command.coverage.observe_coverage.exception import (
    InvalidCoverageException,
)
from src.application.command.validator import valid_id
from src.domain.values.coverage.base import HistoryCheckpoint, HistoryFamily, HistoryGap


def validate_coverage(command: ObserveCoverageCommand) -> None:
    if (
        not isinstance(command.observation_id, UUID)
        or not command.observation_id.int
        or not valid_id(command.guild_id)
        or not isinstance(command.family, HistoryFamily)
        or not isinstance(command.checkpoint, HistoryCheckpoint)
        or command.checkpoint.collector_version is None
        or command.checkpoint.collector_version >= 2**63
        or command.checkpoint.stream_position >= 2**64
        or (command.gap is not None and not isinstance(command.gap, HistoryGap))
    ):
        raise InvalidCoverageException()
