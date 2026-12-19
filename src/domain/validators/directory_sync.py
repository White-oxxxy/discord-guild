import re

from src.domain.aggregates.directory_sync.exception import (
    DirectorySyncObservationConflictException,
)
from src.domain.values.directory_sync.base import DirectorySyncObservation


def valid_item_count(value: object) -> bool:
    return type(value) is int and 0 <= value < 2**32


def valid_failure_code(value: object) -> bool:
    return (
        isinstance(value, str)
        and re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}", value) is not None
    )


def validate_boundaries(
    start: DirectorySyncObservation,
    finish: DirectorySyncObservation,
) -> None:
    if (
        start.guild_id != finish.guild_id
        or start.sync_id != finish.sync_id
        or start.scope != finish.scope
        or start.observation_id == finish.observation_id
        or start.stream_position >= finish.stream_position
        or start.observed_at > finish.observed_at
    ):
        raise DirectorySyncObservationConflictException()
