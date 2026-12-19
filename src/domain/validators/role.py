from typing import TYPE_CHECKING

from src.domain.aggregates.role.exception import (
    InvalidRoleEventException,
    RoleObservationConflictException,
    RoleStreamMismatchException,
)
from src.domain.event.role import (
    GuildRoleChangedDomainEvent,
    GuildRoleCreatedDomainEvent,
    GuildRoleDiscoveredDomainEvent,
    GuildRoleDomainEvent,
)

if TYPE_CHECKING:
    from src.domain.aggregates.role.base import GuildRoleAggregate


class RoleHistoryValidator:
    @staticmethod
    def validate_observation(
        role: GuildRoleAggregate,
        event: GuildRoleDomainEvent,
    ) -> None:
        observation = event.observation

        if role.key is not None and role.key != observation.key:
            raise RoleStreamMismatchException()

        previous = role.last_observation

        if previous is None or observation == previous:
            return

        if (
            observation.stream_position <= previous.stream_position
            or observation.observation_id == previous.observation_id
        ):
            raise RoleObservationConflictException()

    @staticmethod
    def validate_event(
        role: GuildRoleAggregate,
        event: GuildRoleDomainEvent,
    ) -> None:
        RoleHistoryValidator.validate_observation(role, event)

        if role.last_observation == event.observation:
            raise RoleObservationConflictException()

        if role.deleted_at is not None:
            raise InvalidRoleEventException()

        match event:
            case GuildRoleCreatedDomainEvent() | GuildRoleDiscoveredDomainEvent():
                if role.details is not None:
                    raise InvalidRoleEventException()

            case GuildRoleChangedDomainEvent():
                if role.details is None:
                    raise InvalidRoleEventException()
