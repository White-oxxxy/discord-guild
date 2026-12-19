from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

from src.infra.adapters.message_broker.integration_events.guild_directory import (
    GuildDirectoryIntegrationEvent,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildRoleIntegrationEvent(GuildDirectoryIntegrationEvent):
    aggregate_type: Literal["GuildRole"] = "GuildRole"
    guild_id: str
    role_id: str
    valid_from: datetime


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildRoleSnapshotIntegrationEvent(GuildRoleIntegrationEvent):
    event_type: Literal["guild.role.snapshot"] = "guild.role.snapshot"
    name: str = field(repr=False)
    position: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildRoleDeletedIntegrationEvent(GuildRoleIntegrationEvent):
    event_type: Literal["guild.role.deleted"] = "guild.role.deleted"
