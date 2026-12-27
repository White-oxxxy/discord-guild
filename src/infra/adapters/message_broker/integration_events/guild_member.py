from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal
from uuid import UUID

from src.infra.adapters.message_broker.integration_events.guild_directory import (
    GuildDirectoryIntegrationEvent,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberRoles:
    role_ids: tuple[str, ...]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberIntegrationEvent(GuildDirectoryIntegrationEvent):
    aggregate_type: Literal["GuildMember"] = "GuildMember"
    guild_id: str
    user_id: str
    membership_id: UUID
    sync_id: UUID | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberSnapshotIntegrationEvent(GuildMemberIntegrationEvent):
    event_type: Literal["guild.member.snapshot"] = "guild.member.snapshot"
    valid_from: datetime
    joined_at: datetime | None = None
    nickname: str | None = field(default=None, repr=False)
    avatar_hash: str | None = None
    banner_hash: str | None = None
    roles: GuildMemberRoles | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMembershipEndedIntegrationEvent(GuildMemberIntegrationEvent):
    event_type: Literal["guild.membership.ended"] = "guild.membership.ended"
    end_observed_at: datetime
    left_at: datetime | None = None
    end_reason: Literal["gateway", "reconciliation", "audit"]
