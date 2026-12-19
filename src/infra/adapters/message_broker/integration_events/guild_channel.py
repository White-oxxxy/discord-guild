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
class GuildChannelIntegrationEvent(GuildDirectoryIntegrationEvent):
    aggregate_type: Literal["GuildChannel"] = "GuildChannel"
    guild_id: str
    channel_id: str
    valid_from: datetime


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildChannelSnapshotIntegrationEvent(GuildChannelIntegrationEvent):
    event_type: Literal["guild.channel.snapshot"] = "guild.channel.snapshot"
    channel_type: int
    parent_id: str | None = None
    name: str | None = field(default=None, repr=False)
    archived: bool | None = None
    channel_created_at: datetime | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildChannelDeletedIntegrationEvent(GuildChannelIntegrationEvent):
    event_type: Literal["guild.channel.deleted"] = "guild.channel.deleted"
