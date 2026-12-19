from dataclasses import dataclass

from src.domain.event.history import HistoryDomainEvent
from src.domain.values.directory_sync.base import DirectorySyncObservation


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildDirectorySyncDomainEvent(HistoryDomainEvent):
    observation: DirectorySyncObservation


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildDirectorySyncStartedDomainEvent(GuildDirectorySyncDomainEvent):
    event_name = "guild.directory_sync.started"


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildDirectorySyncCompletedDomainEvent(GuildDirectorySyncDomainEvent):
    event_name = "guild.directory_sync.completed"

    item_count: int


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildDirectorySyncFailedDomainEvent(GuildDirectorySyncDomainEvent):
    event_name = "guild.directory_sync.failed"

    failure_code: str
