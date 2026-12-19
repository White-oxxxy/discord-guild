from dataclasses import dataclass, field
from datetime import datetime

from src.domain.event.history import HistoryDomainEvent
from src.domain.values.profile.base import DiscordProfile, ProfileObservation


@dataclass(
    kw_only=True,
    slots=True,
)
class DiscordProfileDomainEvent(HistoryDomainEvent):
    observation: ProfileObservation
    profile: DiscordProfile = field(repr=False)
    occurred_at: datetime | None = None

    @property
    def effective_at(self) -> datetime:
        return self.occurred_at or self.observation.observed_at


@dataclass(
    kw_only=True,
    slots=True,
)
class DiscordProfileDiscoveredDomainEvent(DiscordProfileDomainEvent):
    event_name = "discord.profile.discovered"


@dataclass(
    kw_only=True,
    slots=True,
)
class DiscordProfileChangedDomainEvent(DiscordProfileDomainEvent):
    event_name = "discord.profile.changed"
