from dataclasses import dataclass, field

from src.domain.event.history import HistoryDomainEvent
from src.domain.values.guild_role.base import RoleDetails, RoleObservation


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildRoleDomainEvent(HistoryDomainEvent):
    observation: RoleObservation


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildRoleStateDomainEvent(GuildRoleDomainEvent):
    details: RoleDetails = field(repr=False)


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildRoleDiscoveredDomainEvent(GuildRoleStateDomainEvent):
    event_name = "guild.role.discovered"


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildRoleCreatedDomainEvent(GuildRoleStateDomainEvent):
    event_name = "guild.role.created"


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildRoleChangedDomainEvent(GuildRoleStateDomainEvent):
    event_name = "guild.role.changed"


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildRoleDeletedDomainEvent(GuildRoleDomainEvent):
    event_name = "guild.role.deleted"
