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
class DiscordProfileSnapshotIntegrationEvent(GuildDirectoryIntegrationEvent):
    aggregate_type: Literal["DiscordProfile"] = "DiscordProfile"
    event_type: Literal["discord.profile.snapshot"] = "discord.profile.snapshot"
    user_id: str
    valid_from: datetime
    username: str | None = field(default=None, repr=False)
    global_name: str | None = field(default=None, repr=False)
    avatar_hash: str | None = None
    is_bot: bool | None = None
    banner_hash: str | None = None
