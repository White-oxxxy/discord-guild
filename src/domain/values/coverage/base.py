from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Self
from uuid import UUID

from src.domain.validators.coverage_values import CoverageValueValidator
from src.domain.values.base import CompositeValueObject
from src.domain.values.guild import GuildDiscordIdValue


class HistoryFamily(StrEnum):
    MEMBERSHIP = "membership"
    MEMBER_ROLES = "member_roles"
    ROLES = "roles"
    AUDIT = "audit"


class GapStatus(StrEnum):
    OPEN = "open"
    RECOVERING = "recovering"
    PARTIAL = "partial"
    RESTORED = "restored"
    EXHAUSTED = "exhausted"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CoverageKey(CompositeValueObject):
    guild_id: GuildDiscordIdValue
    family: HistoryFamily

    def __post_init__(self) -> None:
        CoverageValueValidator.validate_key(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class HistoryCheckpoint(CompositeValueObject):
    tracking_started_at: datetime
    checked_through_at: datetime
    stream_position: int
    collector_version: int | None = None

    def __post_init__(self) -> None:
        CoverageValueValidator.validate_checkpoint(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GapInterval(CompositeValueObject):
    start_at: datetime
    end_at: datetime | None = None

    def __post_init__(self) -> None:
        CoverageValueValidator.validate_interval(self)

    def contains(self, other: Self) -> bool:
        return self.start_at <= other.start_at and (
            self.end_at is None
            or (other.end_at is not None and other.end_at <= self.end_at)
        )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class HistoryGap(CompositeValueObject):
    gap_id: UUID
    reason: str
    status: GapStatus
    opened_at: datetime
    remaining: tuple[GapInterval, ...]
    resumed_at: datetime | None = None

    def __post_init__(self) -> None:
        CoverageValueValidator.validate_gap(self)
