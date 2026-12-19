from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from src.domain.values.member.base import MemberRoles
from src.domain.values.profile.base import DiscordProfile, MemberProfile


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DiscordProfileSnapshot:
    aggregate_id: UUID
    aggregate_version: int
    user_id: str
    valid_from: datetime
    profile: DiscordProfile = field(repr=False)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberSnapshot:
    aggregate_id: UUID
    aggregate_version: int
    guild_id: str
    user_id: str
    membership_id: UUID
    sync_id: UUID | None
    valid_from: datetime
    joined_at: datetime | None
    roles: MemberRoles | None
    profile: MemberProfile | None = field(repr=False)
