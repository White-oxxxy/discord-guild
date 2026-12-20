from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from src.domain.validators.role_values import RoleValueValidator
from src.domain.values.base import CompositeValueObject
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import Delivery, Source
from src.domain.values.role import RoleDiscordIdValue


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class RoleKey(CompositeValueObject):
    guild_id: GuildDiscordIdValue
    role_id: RoleDiscordIdValue

    def __post_init__(self) -> None:
        RoleValueValidator.validate_key(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class RoleDetails(CompositeValueObject):
    name: str = field(repr=False)
    position: int
    color: int | None = None
    permissions: int | None = None

    def __post_init__(self) -> None:
        RoleValueValidator.validate_details(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class RoleObservation(CompositeValueObject):
    key: RoleKey
    observation_id: UUID
    stream_position: int
    source: Source
    delivery: Delivery
    observed_at: datetime
    occurred_at: datetime | None = None

    def __post_init__(self) -> None:
        RoleValueValidator.validate_observation(self)
