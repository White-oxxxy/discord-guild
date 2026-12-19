from datetime import datetime

from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.event.profile import (
    DiscordProfileChangedDomainEvent,
    DiscordProfileDiscoveredDomainEvent,
    DiscordProfileDomainEvent,
)
from src.domain.values.profile.base import DiscordProfile, ProfileObservation


class DiscordProfileEventFactory:
    @staticmethod
    def from_observation(
        aggregate: DiscordProfileAggregate,
        observation: ProfileObservation,
        profile: DiscordProfile,
        *,
        occurred_at: datetime | None = None,
    ) -> DiscordProfileDomainEvent:
        event_type = (
            DiscordProfileDiscoveredDomainEvent
            if aggregate.profile is None
            else DiscordProfileChangedDomainEvent
        )

        return event_type(
            aggregate_id=aggregate.id,
            observation=observation,
            profile=profile,
            occurred_at=occurred_at,
        )
