from builtins import sentinel
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.domain.validators.profile_values import (
    validate_discord_profile,
    validate_member_profile,
    validate_profile_observation,
)
from src.domain.values.base import CompositeValueObject
from src.domain.values.member.base import Delivery, Source
from src.domain.values.user import UserDiscordIdValue

UNSET = sentinel("UNSET")


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProfileObservation(CompositeValueObject):
    user_id: UserDiscordIdValue
    observation_id: UUID
    observed_at: datetime
    source: Source
    delivery: Delivery

    def __post_init__(self) -> None:
        validate_profile_observation(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DiscordProfile(CompositeValueObject):
    username: str | UNSET = UNSET
    global_name: str | None | UNSET = UNSET
    avatar_hash: str | None | UNSET = UNSET
    banner_hash: str | None | UNSET = UNSET
    is_bot: bool | UNSET = UNSET

    def __post_init__(self) -> None:
        validate_discord_profile(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberProfile(CompositeValueObject):
    nickname: str | None | UNSET = UNSET
    avatar_hash: str | None | UNSET = UNSET
    banner_hash: str | None | UNSET = UNSET

    def __post_init__(self) -> None:
        validate_member_profile(self)
