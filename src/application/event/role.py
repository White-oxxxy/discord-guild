from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from src.domain.values.guild_role.base import RoleDetails


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildRoleSnapshot:
    aggregate_id: UUID
    aggregate_version: int
    guild_id: str
    role_id: str
    valid_from: datetime
    details: RoleDetails = field(repr=False)
