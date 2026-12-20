from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

from src.domain.values.member.base import Delivery, Source


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class _HistoryRevision:
    guild_id: str
    user_id: str
    membership_id: UUID
    fact_id: UUID
    revision: int
    stream_position: int

    event_id: UUID
    event_version: int
    aggregate_id: UUID
    aggregate_version: int
    aggregate_type: Literal["GuildMember"] = "GuildMember"
    source_context: Literal["GuildDirectory"] = "GuildDirectory"

    observation_id: UUID
    source: Source
    delivery: Delivery
    supporting_observation_ids: tuple[UUID, ...] = ()

    observed_at: datetime
    recorded_at: datetime
    occurred_at: datetime | None = None
    last_confirmed_at: datetime | None = None
    first_conflicting_at: datetime | None = None

    retracted: bool = False
    correction_reason: str | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MembershipRevision(_HistoryRevision):
    event_type: Literal["guild.membership.recorded"] = "guild.membership.recorded"
    action: Literal["discovered", "joined", "left"]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberRoleRevision(_HistoryRevision):
    event_type: Literal["guild.member_role.recorded"] = "guild.member_role.recorded"
    role_id: str
    action: Literal[
        "initial",
        "assigned",
        "removed",
        "role_deleted",
        "membership_ended",
    ]


type MemberHistoryRevision = MembershipRevision | MemberRoleRevision
