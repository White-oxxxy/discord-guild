from dataclasses import dataclass, field
from datetime import datetime
from typing import override

from src.domain.aggregates.history.base import HistoryAggregate
from src.domain.aggregates.role.exception import InvalidRoleEventException
from src.domain.event.base import DomainEvent
from src.domain.event.role import (
    GuildRoleChangedDomainEvent,
    GuildRoleCreatedDomainEvent,
    GuildRoleDeletedDomainEvent,
    GuildRoleDiscoveredDomainEvent,
    GuildRoleDomainEvent,
)
from src.domain.policies.role import RoleObservationPolicy, merge_details
from src.domain.validators.role import RoleHistoryValidator
from src.domain.values.guild_role.base import RoleDetails, RoleKey, RoleObservation


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildRoleAggregate(HistoryAggregate):
    stream_name = "guild-role"

    key: RoleKey | None = field(default=None, init=False)
    details: RoleDetails | None = field(default=None, init=False, repr=False)
    discovered_at: datetime | None = field(default=None, init=False)
    creation_observed_at: datetime | None = field(default=None, init=False)
    created_at: datetime | None = field(default=None, init=False)
    deleted_at: datetime | None = field(default=None, init=False)
    last_observation: RoleObservation | None = field(default=None, init=False)

    def observe(
        self,
        event: GuildRoleDomainEvent,
    ) -> None:
        if not RoleObservationPolicy.accepts(self, event):
            self._check_stream(event)
            RoleHistoryValidator.validate_observation(self, event)
            return

        self._apply(event)

    @override
    def _when(
        self,
        event: DomainEvent,
    ) -> None:
        if not isinstance(event, GuildRoleDomainEvent):
            raise InvalidRoleEventException()

        RoleHistoryValidator.validate_event(self, event)
        observation = event.observation

        match event:
            case GuildRoleDiscoveredDomainEvent():
                self.discovered_at = observation.observed_at
                self.details = event.details

            case GuildRoleCreatedDomainEvent():
                self.creation_observed_at = observation.observed_at
                self.created_at = observation.occurred_at
                self.details = event.details

            case GuildRoleChangedDomainEvent():
                self.details = merge_details(self.details, event.details)

            case GuildRoleDeletedDomainEvent():
                self.deleted_at = observation.occurred_at or observation.observed_at

            case _:
                raise InvalidRoleEventException()

        self.key = observation.key
        self.last_observation = observation
