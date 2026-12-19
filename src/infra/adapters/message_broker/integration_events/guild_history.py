from dataclasses import dataclass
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
class GuildHistoryIntegrationEvent(GuildDirectoryIntegrationEvent):
    aggregate_type: Literal["GuildMember"] = "GuildMember"
    guild_id: str
    user_id: str
    membership_id: UUID
    fact_id: UUID
    revision: int
    stream_position: int
    observation_id: UUID
    supporting_observation_ids: tuple[UUID, ...] = ()
    source: Literal["gateway", "reconciliation", "audit"]
    delivery: Literal["live", "resume", "import", "unknown"]
    observed_at: datetime
    occurred_at: datetime | None = None
    last_confirmed_at: datetime | None = None
    first_conflicting_at: datetime | None = None
    retracted: bool


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMembershipRecordedIntegrationEvent(GuildHistoryIntegrationEvent):
    event_type: Literal["guild.membership.recorded"] = "guild.membership.recorded"
    action: Literal["discovered", "joined", "left"]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildMemberRoleRecordedIntegrationEvent(GuildHistoryIntegrationEvent):
    event_type: Literal["guild.member_role.recorded"] = "guild.member_role.recorded"
    role_id: str
    action: Literal[
        "initial", "assigned", "removed", "role_deleted", "membership_ended"
    ]


def effective_at(event: GuildHistoryIntegrationEvent) -> datetime:
    return event.occurred_at or event.observed_at
