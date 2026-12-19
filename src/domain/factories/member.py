from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from src.domain.aggregates.member.exception import (
    InvalidFactRevisionException,
    InvalidRoleChangeException,
    MembershipConflictException,
)
from src.domain.entities.member import MemberFact
from src.domain.event.member import (
    EmptyRolesDiscoveredDomainEvent,
    GuildMemberDiscoveredDomainEvent,
    GuildMemberDomainEvent,
    GuildMemberJoinedDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberProfileChangedDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.policies.member import MemberObservationPolicy
from src.domain.validators.member import MemberHistoryValidator, validate_presence
from src.domain.validators.values import require_utc, require_uuid
from src.domain.values.entity import EntityIdValue
from src.domain.values.member.base import MemberObservation, MemberRoles
from src.domain.values.profile.base import MemberProfile

if TYPE_CHECKING:
    from src.domain.aggregates.member.base import GuildMemberAggregate


class MemberEventFactory:
    @staticmethod
    def from_observation(
        member: GuildMemberAggregate,
        observation: MemberObservation,
        *,
        joined: bool,
        joined_at: datetime | None = None,
        roles: MemberRoles | None = None,
        profile: MemberProfile | None = None,
        profile_occurred_at: datetime | None = None,
        opening_fact: MemberFact | None = None,
    ) -> list[GuildMemberDomainEvent]:
        validate_presence(joined, joined_at, roles)
        MemberHistoryValidator.validate_observation(member, observation)

        if member.last_observation == observation:
            return []

        events: list[GuildMemberDomainEvent] = []
        period = member.membership_id

        if period is None:
            opening = MemberEventFactory.opening(
                member.id,
                observation,
                joined=joined,
                joined_at=joined_at,
            )

            events.append(opening)
            period = opening.membership_id
        elif joined_at is not None and MemberObservationPolicy.should_confirm_join(
            member,
            joined_at,
        ):
            if opening_fact is None or opening_fact.id.value != period:
                raise InvalidFactRevisionException()

            confirmation = MemberEventFactory.confirmation(
                member,
                opening_fact,
                observation,
                joined_at,
            )

            if confirmation is not None:
                events.append(confirmation)

        if roles is not None:
            events.extend(
                MemberEventFactory.role_changes(member, observation, period, roles)
            )

        if profile is not None:
            events.append(
                GuildMemberProfileChangedDomainEvent(
                    aggregate_id=member.id,
                    observation=observation,
                    membership_id=period,
                    profile=profile,
                    occurred_at=profile_occurred_at,
                )
            )

        return events

    @staticmethod
    def opening(
        aggregate_id: EntityIdValue,
        observation: MemberObservation,
        *,
        joined: bool,
        joined_at: datetime | None,
    ) -> GuildMemberJoinedDomainEvent | GuildMemberDiscoveredDomainEvent:
        event_type = (
            GuildMemberJoinedDomainEvent
            if joined or joined_at is not None
            else GuildMemberDiscoveredDomainEvent
        )

        return event_type(
            aggregate_id=aggregate_id,
            observation=observation,
            occurred_at=joined_at,
        )

    @staticmethod
    def role_changes(
        member: GuildMemberAggregate,
        observation: MemberObservation,
        membership_id: UUID,
        roles: MemberRoles,
    ) -> list[GuildMemberDomainEvent]:
        if not isinstance(roles, MemberRoles):
            raise InvalidRoleChangeException()

        require_uuid(membership_id)

        if member.membership_id is not None and member.membership_id != membership_id:
            raise MembershipConflictException()

        if member.roles is None and not roles.ids:
            return [
                EmptyRolesDiscoveredDomainEvent(
                    aggregate_id=member.id,
                    observation=observation,
                    membership_id=membership_id,
                )
            ]

        removed, added = MemberObservationPolicy.role_changes(member.roles, roles)
        addition = (
            MemberRoleDiscoveredDomainEvent
            if member.roles is None
            else MemberRoleAssignedDomainEvent
        )

        events: list[GuildMemberDomainEvent] = [
            MemberRoleRemovedDomainEvent(
                aggregate_id=member.id,
                observation=observation,
                membership_id=membership_id,
                role_id=role,
            )
            for role in removed
        ]

        events.extend(
            addition(
                aggregate_id=member.id,
                observation=observation,
                membership_id=membership_id,
                role_id=role,
            )
            for role in added
        )

        return events

    @staticmethod
    def departure(
        member: GuildMemberAggregate,
        observation: MemberObservation,
        membership_id: UUID,
    ) -> list[GuildMemberDomainEvent]:
        require_uuid(membership_id)

        if member.membership_id != membership_id:
            raise MembershipConflictException()

        roles = member.roles.ids if member.roles is not None else frozenset()

        events: list[GuildMemberDomainEvent] = [
            MemberRoleEndedWithMembershipDomainEvent(
                aggregate_id=member.id,
                membership_id=membership_id,
                observation=observation,
                role_id=role,
            )
            for role in sorted(roles, key=lambda role: role.value)
        ]

        events.append(
            GuildMemberLeftDomainEvent(
                aggregate_id=member.id,
                membership_id=membership_id,
                observation=observation,
            )
        )

        return events

    @staticmethod
    def confirmation(
        member: GuildMemberAggregate,
        fact: MemberFact,
        observation: MemberObservation,
        occurred_at: datetime,
    ) -> MemberFactTimeConfirmedDomainEvent | None:
        MemberHistoryValidator.validate_observation(member, observation)
        require_utc(occurred_at)

        if not MemberObservationPolicy.should_confirm(
            member,
            fact,
            observation,
            occurred_at,
        ):
            return None

        return MemberFactTimeConfirmedDomainEvent(
            aggregate_id=fact.origin.aggregate_id,
            observation=observation,
            membership_id=fact.origin.membership_id,
            fact_id=fact.id.value,
            revision=fact.revision + 1,
            occurred_at=occurred_at,
        )
