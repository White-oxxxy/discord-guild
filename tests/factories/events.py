from dataclasses import replace
from datetime import UTC, datetime
from uuid import uuid4

from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.event.directory_sync import (
    GuildDirectorySyncCompletedDomainEvent,
    GuildDirectorySyncDomainEvent,
    GuildDirectorySyncFailedDomainEvent,
    GuildDirectorySyncStartedDomainEvent,
)
from src.domain.event.history import HistoryDomainEvent
from src.domain.event.member import (
    GuildMemberDomainEvent,
    GuildMemberOpeningDomainEvent,
    GuildMemberProfileChangedDomainEvent,
    MemberFactCorrectedDomainEvent,
    MemberFactRevisionDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndingTimeConfirmedDomainEvent,
)
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.event.profile import DiscordProfileDomainEvent
from src.domain.event.role import GuildRoleDomainEvent, GuildRoleStateDomainEvent
from src.domain.values.coverage.base import (
    CoverageKey,
    HistoryCheckpoint,
    HistoryFamily,
)
from src.domain.values.directory_sync.base import DirectorySyncObservation
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.guild_role.base import RoleDetails, RoleKey
from src.domain.values.member.base import Delivery, MemberAuditEntry, MemberKey, Source
from src.domain.values.profile.base import DiscordProfile, MemberProfile
from src.domain.values.role import RoleDiscordIdValue
from src.domain.values.user import UserDiscordIdValue
from tests.factories.history import observation, profile_observation, role_observation


def make_event(event_class: type[HistoryDomainEvent]) -> HistoryDomainEvent:
    aggregate_id = EntityIdValue(uuid4())
    guild_id = GuildDiscordIdValue("11")

    if issubclass(event_class, GuildDirectorySyncDomainEvent):
        boundary = DirectorySyncObservation(
            guild_id=guild_id,
            sync_id=uuid4(),
            scope="members",
            observation_id=uuid4(),
            stream_position=1,
            observed_at=datetime(2026, 12, 1, tzinfo=UTC),
            delivery=Delivery.IMPORT,
        )

        if issubclass(event_class, GuildDirectorySyncCompletedDomainEvent):
            return event_class(
                aggregate_id=aggregate_id, observation=boundary, item_count=0
            )

        if issubclass(event_class, GuildDirectorySyncFailedDomainEvent):
            return event_class(
                aggregate_id=aggregate_id,
                observation=boundary,
                failure_code="missing_access",
            )

        return GuildDirectorySyncStartedDomainEvent(
            aggregate_id=aggregate_id, observation=boundary
        )

    if issubclass(event_class, DiscordProfileDomainEvent):
        return event_class(
            aggregate_id=aggregate_id,
            observation=profile_observation(1),
            profile=DiscordProfile(global_name=None, is_bot=False),
        )

    if issubclass(event_class, GuildRoleDomainEvent):
        role_key = RoleKey(guild_id=guild_id, role_id=RoleDiscordIdValue("33"))
        observed_role = role_observation(role_key, 1)

        if issubclass(event_class, GuildRoleStateDomainEvent):
            return event_class(
                aggregate_id=aggregate_id,
                observation=observed_role,
                details=RoleDetails(name="Mods", position=0),
            )

        return event_class(aggregate_id=aggregate_id, observation=observed_role)

    if issubclass(event_class, GuildHistoryCoverageChangedDomainEvent):
        start = datetime(2026, 12, 1, tzinfo=UTC)

        return event_class(
            aggregate_id=aggregate_id,
            key=CoverageKey(guild_id=guild_id, family=HistoryFamily.MEMBER_ROLES),
            checkpoint=HistoryCheckpoint(
                tracking_started_at=start,
                checked_through_at=start,
                stream_position=0,
            ),
        )

    key = MemberKey(guild_id=guild_id, user_id=UserDiscordIdValue("22"))
    observed = observation(key, 1)
    membership_id = uuid4()

    if issubclass(event_class, GuildMemberAuditObservedDomainEvent):
        return event_class(
            aggregate_id=aggregate_id,
            observation=replace(observed, source=Source.AUDIT),
            entry=MemberAuditEntry(
                audit_entry_id="55",
                audit_created_at=observed.observed_at,
                action="role_update",
                added_role_ids=("33",),
            ),
        )

    if issubclass(event_class, GuildMemberOpeningDomainEvent):
        return event_class(aggregate_id=aggregate_id, observation=observed)

    if issubclass(event_class, MemberRoleDomainEvent):
        return event_class(
            aggregate_id=aggregate_id,
            membership_id=membership_id,
            observation=observed,
            role_id=RoleDiscordIdValue("33"),
        )

    if issubclass(event_class, GuildMemberProfileChangedDomainEvent):
        return event_class(
            aggregate_id=aggregate_id,
            membership_id=membership_id,
            observation=observed,
            profile=MemberProfile(nickname=None, banner_hash="banner"),
        )

    if issubclass(event_class, MemberRoleEndingTimeConfirmedDomainEvent):
        return event_class(
            aggregate_id=aggregate_id,
            membership_id=membership_id,
            observation=replace(observed, source=Source.RECONCILIATION),
            fact_id=uuid4(),
            departure_fact_id=uuid4(),
            revision=2,
            occurred_at=observed.observed_at,
        )

    if issubclass(
        event_class,
        (MemberFactTimeConfirmedDomainEvent, MemberFactCorrectedDomainEvent),
    ):
        return event_class(
            aggregate_id=aggregate_id,
            membership_id=membership_id,
            observation=observed,
            fact_id=membership_id,
            revision=2,
            occurred_at=observed.observed_at,
        )

    if issubclass(event_class, MemberFactRevisionDomainEvent):
        return event_class(
            aggregate_id=aggregate_id,
            membership_id=membership_id,
            observation=observed,
            fact_id=membership_id,
            revision=2,
        )

    if issubclass(event_class, GuildMemberDomainEvent):
        return event_class(
            aggregate_id=aggregate_id,
            membership_id=membership_id,
            observation=observed,
        )

    raise ValueError(event_class)
