from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal
from uuid import UUID

from src.infra.adapters.message_broker.integration_events.discord import (
    DiscordObservation,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObservedMemberRoles:
    role_ids: tuple[str, ...]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObservedProfileText:
    value: str | None = field(repr=False)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObservedDiscordProfile:
    username: str | None = field(default=None, repr=False)
    global_name: ObservedProfileText | None = None
    avatar_hash: ObservedProfileText | None = None
    banner_hash: ObservedProfileText | None = None
    is_bot: bool | None = None
    occurred_at: datetime | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObservedMemberProfile:
    nickname: ObservedProfileText | None = None
    avatar_hash: ObservedProfileText | None = None
    banner_hash: ObservedProfileText | None = None
    occurred_at: datetime | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DirectoryObservation(DiscordObservation):
    source: Literal["gateway", "reconciliation", "audit"]
    source_key: str
    delivery: Literal["live", "resume", "import", "unknown"]
    stream_position: int
    sync_id: UUID | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberObservedIntegrationEvent(DirectoryObservation):
    event_type: Literal["guild.member.observed"] = "guild.member.observed"
    user_id: str
    action: Literal["add", "update", "remove", "snapshot"]
    joined_at: datetime | None = None
    roles: ObservedMemberRoles | None = None
    discord_profile: ObservedDiscordProfile | None = field(default=None, repr=False)
    member_profile: ObservedMemberProfile | None = field(default=None, repr=False)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildRoleObservedIntegrationEvent(DirectoryObservation):
    event_type: Literal["guild.role.observed"] = "guild.role.observed"
    role_id: str
    action: Literal["create", "update", "delete", "snapshot"]
    name: str | None = field(default=None, repr=False)
    position: int | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberAuditObservedIntegrationEvent(DirectoryObservation):
    event_type: Literal["guild.member_audit.observed"] = "guild.member_audit.observed"
    user_id: str
    audit_entry_id: str
    audit_created_at: datetime
    action: Literal["role_update", "kick"]
    added_role_ids: tuple[str, ...] = ()
    removed_role_ids: tuple[str, ...] = ()


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildDirectorySyncObservedIntegrationEvent(DirectoryObservation):
    event_type: Literal["guild.directory_sync.observed"] = (
        "guild.directory_sync.observed"
    )
    sync_id: UUID = field()
    scope: Literal["members", "roles"]
    status: Literal["started", "completed", "failed"]
    item_count: int | None = None
    failure_code: str | None = None
