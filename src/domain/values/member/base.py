from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from src.domain.validators.member_values import (
    validate_key,
    validate_observation,
    validate_roles,
)
from src.domain.values.base import CompositeValueObject
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.role import RoleDiscordIdValue
from src.domain.values.user import UserDiscordIdValue


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberKey(CompositeValueObject):
    guild_id: GuildDiscordIdValue
    user_id: UserDiscordIdValue

    def __post_init__(self) -> None:
        validate_key(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberRoles(CompositeValueObject):
    ids: frozenset[RoleDiscordIdValue]

    def __post_init__(self) -> None:
        validate_roles(self)


class Source(StrEnum):
    GATEWAY = "gateway"
    RECONCILIATION = "reconciliation"
    AUDIT = "audit"


class Delivery(StrEnum):
    LIVE = "live"
    RESUME = "resume"
    IMPORT = "import"
    UNKNOWN = "unknown"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberObservation(CompositeValueObject):
    key: MemberKey
    observation_id: UUID
    position: int
    source: Source
    delivery: Delivery
    observed_at: datetime
    last_confirmed_at: datetime | None = None
    first_conflicting_at: datetime | None = None

    def __post_init__(self) -> None:
        validate_observation(self)
