from dataclasses import replace
from typing import TYPE_CHECKING

from src.domain.event.role import (
    GuildRoleChangedDomainEvent,
    GuildRoleDeletedDomainEvent,
    GuildRoleDomainEvent,
    GuildRoleStateDomainEvent,
)
from src.domain.values.guild_role.base import RoleDetails

if TYPE_CHECKING:
    from src.domain.aggregates.role.base import GuildRoleAggregate


def merge_details(
    current: RoleDetails | None,
    incoming: RoleDetails,
) -> RoleDetails:
    if current is None:
        return incoming

    return replace(
        incoming,
        color=current.color if incoming.color is None else incoming.color,
        permissions=(
            current.permissions
            if incoming.permissions is None
            else incoming.permissions
        ),
    )


class RoleObservationPolicy:
    @staticmethod
    def accepts(
        role: GuildRoleAggregate,
        event: GuildRoleDomainEvent,
    ) -> bool:
        if isinstance(event, GuildRoleDeletedDomainEvent):
            return role.deleted_at is None

        if role.deleted_at is not None:
            return True

        if isinstance(event, GuildRoleStateDomainEvent) and (
            isinstance(event, GuildRoleChangedDomainEvent)
            or event.observation == role.last_observation
        ):
            return merge_details(role.details, event.details) != role.details

        return True
