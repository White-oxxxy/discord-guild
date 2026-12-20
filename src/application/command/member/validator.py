from collections.abc import Iterable
from dataclasses import fields
from datetime import datetime

from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    InvalidObservationException,
    ObservationIdentityConflictException,
)
from src.application.command.validator import utc, valid_id, validate_observation
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    MemberRoleAssignedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleRetractedDomainEvent,
)
from src.domain.policies.profile import ProfileUpdatePolicy
from src.domain.values.profile.base import UNSET, DiscordProfile, MemberProfile


class MemberCommandValidator:
    def validate(self, command: ObserveGuildMemberCommand) -> None:
        validate_observation(command, InvalidObservationException, command.user_id)

        if command.action == "snapshot":
            if command.source != "reconciliation" or command.sync_id is None:
                raise InvalidObservationException()

        elif (
            command.action not in ("add", "update", "remove")
            or command.source != "gateway"
            or command.sync_id is not None
        ):
            raise InvalidObservationException()

        if command.role_ids is not None and (
            not isinstance(command.role_ids, tuple)
            or not all(valid_id(role) for role in command.role_ids)
            or len(set(command.role_ids)) != len(command.role_ids)
        ):
            raise InvalidObservationException()

        if command.joined_at is not None and (
            not utc(command.joined_at) or command.joined_at > command.observed_at
        ):
            raise InvalidObservationException()

        for profile, expected, occurred_at in (
            (
                command.discord_profile,
                DiscordProfile,
                command.discord_profile_occurred_at,
            ),
            (command.member_profile, MemberProfile, command.member_profile_occurred_at),
        ):
            if profile is not None and not isinstance(profile, expected):
                raise InvalidObservationException()

            if occurred_at is not None and (
                profile is None
                or not utc(occurred_at)
                or occurred_at > command.observed_at
            ):
                raise InvalidObservationException()

    def validate_profile[Profile: (MemberProfile, DiscordProfile)](
        self,
        incoming: Profile,
        events: Iterable[tuple[datetime, Profile]],
        effective_at: datetime,
    ) -> None:
        current: Profile | None = None
        versions: dict[str, datetime] = {}

        for timestamp, profile in events:
            if timestamp <= effective_at:
                current, versions = ProfileUpdatePolicy.merge(
                    current, profile, versions, timestamp
                )

        if current is None:
            raise ObservationIdentityConflictException()

        for field in fields(incoming):
            value = getattr(incoming, field.name)

            if value is not UNSET and value != getattr(current, field.name):
                raise ObservationIdentityConflictException()

    def validate_roles(
        self,
        member: GuildMemberAggregate,
        role_ids: tuple[str, ...],
        earlier: list[DomainEvent],
        history: list[DomainEvent],
    ) -> None:
        if member.roles is None or {role.value for role in member.roles.ids} != set(
            role_ids
        ):
            raise ObservationIdentityConflictException()

        withdrawn = {
            event.fact_id
            for event in history
            if isinstance(event, MemberRoleRetractedDomainEvent)
            and event.membership_id == member.membership_id
        }

        if not withdrawn:
            return

        affected: set[str] = set()

        for event in earlier:
            if (
                not isinstance(event, MemberRoleDomainEvent)
                or event.id not in withdrawn
            ):
                continue

            if isinstance(
                event, (MemberRoleAssignedDomainEvent, MemberRoleDiscoveredDomainEvent)
            ):
                affected.add(event.role_id.value)
            else:
                affected.discard(event.role_id.value)

        if affected:
            raise ObservationIdentityConflictException()
