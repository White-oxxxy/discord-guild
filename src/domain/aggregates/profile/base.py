from dataclasses import dataclass, field
from datetime import datetime
from typing import override

from src.domain.aggregates.history.base import HistoryAggregate
from src.domain.aggregates.profile.exception import InvalidProfileEventException
from src.domain.event.base import DomainEvent
from src.domain.event.profile import DiscordProfileDomainEvent
from src.domain.policies.profile import ProfileObservationPolicy, ProfileUpdatePolicy
from src.domain.validators.profile import ProfileHistoryValidator
from src.domain.values.profile.base import DiscordProfile, ProfileObservation
from src.domain.values.user import UserDiscordIdValue


@dataclass(
    kw_only=True,
    slots=True,
)
class DiscordProfileAggregate(HistoryAggregate):
    stream_name = "discord-profile"

    user_id: UserDiscordIdValue | None = field(default=None, init=False)
    profile: DiscordProfile | None = field(default=None, init=False, repr=False)
    last_observation: ProfileObservation | None = field(default=None, init=False)
    _profile_versions: dict[str, datetime] = field(default_factory=dict, init=False)

    @property
    def valid_from(self) -> datetime | None:
        return max(self._profile_versions.values(), default=None)

    def observe(
        self,
        event: DiscordProfileDomainEvent,
    ) -> None:
        if not ProfileObservationPolicy.accepts(self, event):
            self._check_stream(event)
            ProfileHistoryValidator.validate_observation(self, event)
            return

        self._apply(event)

    @override
    def _when(
        self,
        event: DomainEvent,
    ) -> None:
        if not isinstance(event, DiscordProfileDomainEvent):
            raise InvalidProfileEventException()

        ProfileHistoryValidator.validate_event(self, event)

        self.profile, self._profile_versions = ProfileUpdatePolicy.merge(
            self.profile,
            event.profile,
            self._profile_versions,
            event.effective_at,
        )

        self.user_id = event.observation.user_id
        self.last_observation = event.observation
