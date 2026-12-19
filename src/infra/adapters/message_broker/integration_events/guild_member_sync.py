from dataclasses import dataclass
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
class GuildMemberSyncIntegrationEvent(GuildDirectoryIntegrationEvent):
    aggregate_type: Literal["GuildMemberSync"] = "GuildMemberSync"
    guild_id: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberSyncStartedIntegrationEvent(GuildMemberSyncIntegrationEvent):
    event_type: Literal["guild.member_sync.started"] = "guild.member_sync.started"
    started_at: datetime


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberSyncCompletedIntegrationEvent(GuildMemberSyncIntegrationEvent):
    event_type: Literal["guild.member_sync.completed"] = "guild.member_sync.completed"
    finished_at: datetime
    member_count: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberSyncFailedIntegrationEvent(GuildMemberSyncIntegrationEvent):
    event_type: Literal["guild.member_sync.failed"] = "guild.member_sync.failed"
    finished_at: datetime
    failure_code: str
