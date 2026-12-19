from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.event.role import (
    GuildRoleChangedDomainEvent,
    GuildRoleCreatedDomainEvent,
    GuildRoleDiscoveredDomainEvent,
    GuildRoleStateDomainEvent,
)
from src.domain.values.guild_role.base import RoleDetails, RoleObservation


class GuildRoleEventFactory:
    @staticmethod
    def from_observation(
        aggregate: GuildRoleAggregate,
        observation: RoleObservation,
        details: RoleDetails,
        *,
        created: bool = False,
    ) -> GuildRoleStateDomainEvent:
        if created:
            event_type = GuildRoleCreatedDomainEvent
        elif aggregate.details is None:
            event_type = GuildRoleDiscoveredDomainEvent
        else:
            event_type = GuildRoleChangedDomainEvent

        return event_type(
            aggregate_id=aggregate.id,
            observation=observation,
            details=details,
        )
