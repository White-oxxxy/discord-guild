from typing import TYPE_CHECKING

from src.domain.aggregates.profile.exception import (
    InvalidProfileEventException,
    ProfileStreamMismatchException,
)
from src.domain.event.profile import (
    DiscordProfileChangedDomainEvent,
    DiscordProfileDiscoveredDomainEvent,
    DiscordProfileDomainEvent,
)
from src.domain.validators.values import require_utc
from src.domain.values.profile.base import DiscordProfile

if TYPE_CHECKING:
    from src.domain.aggregates.profile.base import DiscordProfileAggregate


class ProfileHistoryValidator:
    @staticmethod
    def validate_observation(
        aggregate: DiscordProfileAggregate,
        event: DiscordProfileDomainEvent,
    ) -> None:
        if (
            aggregate.user_id is not None
            and aggregate.user_id != event.observation.user_id
        ):
            raise ProfileStreamMismatchException()

    @staticmethod
    def validate_event(
        aggregate: DiscordProfileAggregate,
        event: DiscordProfileDomainEvent,
    ) -> None:
        ProfileHistoryValidator.validate_observation(aggregate, event)

        if event.occurred_at is not None:
            require_utc(event.occurred_at)

        expected = (
            DiscordProfileDiscoveredDomainEvent
            if aggregate.profile is None
            else DiscordProfileChangedDomainEvent
        )

        if not isinstance(event, expected) or not isinstance(
            event.profile, DiscordProfile
        ):
            raise InvalidProfileEventException()
