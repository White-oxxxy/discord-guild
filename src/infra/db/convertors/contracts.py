from src.domain.event import (
    coverage,
    directory_sync,
    member,
    member_audit,
    profile,
    role,
)
from src.domain.event.history import HistoryDomainEvent
from src.domain.event_store.base import DomainEventTypeMap

HISTORY_EVENTS: tuple[type[HistoryDomainEvent], ...] = (
    profile.DiscordProfileDiscoveredDomainEvent,
    profile.DiscordProfileChangedDomainEvent,
    member.GuildMemberDiscoveredDomainEvent,
    member.GuildMemberJoinedDomainEvent,
    member.GuildMemberLeftDomainEvent,
    member.GuildMemberProfileChangedDomainEvent,
    member.EmptyRolesDiscoveredDomainEvent,
    member.MemberRoleDiscoveredDomainEvent,
    member.MemberRoleAssignedDomainEvent,
    member.MemberRoleRemovedDomainEvent,
    member.MemberRoleDeletedDomainEvent,
    member.MemberRoleEndedWithMembershipDomainEvent,
    member.MemberFactTimeConfirmedDomainEvent,
    member.MemberJoinRecoveredDomainEvent,
    member.MembershipCorrectedDomainEvent,
    member.MemberRoleCorrectedDomainEvent,
    member.MemberRoleEndingTimeConfirmedDomainEvent,
    member.MembershipRetractedDomainEvent,
    member.MemberRoleRetractedDomainEvent,
    member_audit.GuildMemberAuditObservedDomainEvent,
    directory_sync.GuildDirectorySyncStartedDomainEvent,
    directory_sync.GuildDirectorySyncCompletedDomainEvent,
    directory_sync.GuildDirectorySyncFailedDomainEvent,
    role.GuildRoleDiscoveredDomainEvent,
    role.GuildRoleCreatedDomainEvent,
    role.GuildRoleChangedDomainEvent,
    role.GuildRoleDeletedDomainEvent,
    coverage.GuildHistoryCoverageChangedDomainEvent,
)


def create_domain_event_type_map() -> DomainEventTypeMap:
    contracts = DomainEventTypeMap()

    for event_class in HISTORY_EVENTS:
        contracts.register(
            event_name=event_class.event_name,
            version=1,
            event_class=event_class,
        )

    return contracts
