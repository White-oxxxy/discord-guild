from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID

from src.domain.event.history import HistoryDomainEvent
from src.domain.values.member.base import MemberObservation
from src.domain.values.profile.base import MemberProfile
from src.domain.values.role import RoleDiscordIdValue


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberDomainEvent(HistoryDomainEvent):
    membership_id: UUID
    observation: MemberObservation


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberFactDomainEvent(GuildMemberDomainEvent):
    occurred_at: datetime | None = None

    @property
    def effective_at(self) -> datetime:
        return self.occurred_at or self.observation.observed_at


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberOpeningDomainEvent(GuildMemberFactDomainEvent):
    membership_id: UUID = field(init=False)

    def __post_init__(self) -> None:
        super().__post_init__()

        self.membership_id = self.id


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberDiscoveredDomainEvent(GuildMemberOpeningDomainEvent):
    event_name = "guild.member.discovered"


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberJoinedDomainEvent(GuildMemberOpeningDomainEvent):
    event_name = "guild.member.joined"


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberLeftDomainEvent(GuildMemberFactDomainEvent):
    event_name = "guild.member.left"


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberProfileChangedDomainEvent(GuildMemberDomainEvent):
    event_name = "guild.member.profile_changed"

    profile: MemberProfile = field(repr=False)
    occurred_at: datetime | None = None

    @property
    def effective_at(self) -> datetime:
        return self.occurred_at or self.observation.observed_at


@dataclass(
    kw_only=True,
    slots=True,
)
class EmptyRolesDiscoveredDomainEvent(GuildMemberDomainEvent):
    event_name = "guild.member.empty_roles_discovered"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberRoleDomainEvent(GuildMemberFactDomainEvent):
    role_id: RoleDiscordIdValue


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberRoleDiscoveredDomainEvent(MemberRoleDomainEvent):
    event_name = "guild.member.role_discovered"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberRoleAssignedDomainEvent(MemberRoleDomainEvent):
    event_name = "guild.member.role_assigned"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberRoleRemovedDomainEvent(MemberRoleDomainEvent):
    event_name = "guild.member.role_removed"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberRoleDeletedDomainEvent(MemberRoleDomainEvent):
    event_name = "guild.member.role_deleted"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberRoleEndedWithMembershipDomainEvent(MemberRoleDomainEvent):
    event_name = "guild.member.role_ended_with_membership"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberFactRevisionDomainEvent(GuildMemberDomainEvent):
    fact_id: UUID
    revision: int


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberFactTimeConfirmedDomainEvent(MemberFactRevisionDomainEvent):
    event_name = "guild.member.fact_time_confirmed"

    occurred_at: datetime


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberFactTimeRevokedDomainEvent(MemberFactRevisionDomainEvent):
    event_name = "guild.member.fact_time_revoked"

    time_event_id: UUID


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberJoinRecoveredDomainEvent(MemberFactTimeConfirmedDomainEvent):
    event_name = "guild.member.join_recovered"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberFactCorrectedDomainEvent(MemberFactRevisionDomainEvent):
    occurred_at: datetime


@dataclass(
    kw_only=True,
    slots=True,
)
class MembershipCorrectedDomainEvent(MemberFactCorrectedDomainEvent):
    event_name = "guild.member.membership_corrected"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberRoleCorrectedDomainEvent(MemberFactCorrectedDomainEvent):
    event_name = "guild.member.role_corrected"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberRoleEndingTimeConfirmedDomainEvent(MemberRoleCorrectedDomainEvent):
    event_name = "guild.member.role_ending_time_confirmed"

    departure_fact_id: UUID


@dataclass(
    kw_only=True,
    slots=True,
)
class MembershipRetractedDomainEvent(MemberFactRevisionDomainEvent):
    event_name = "guild.member.membership_retracted"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberRoleRetractedDomainEvent(MemberFactRevisionDomainEvent):
    event_name = "guild.member.role_retracted"
