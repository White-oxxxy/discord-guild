from datetime import datetime
from typing import TYPE_CHECKING

from src.domain.aggregates.member.exception import (
    InvalidFactRevisionException,
    MembershipConflictException,
)
from src.domain.event.member import (
    EmptyRolesDiscoveredDomainEvent,
    GuildMemberDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberOpeningDomainEvent,
    MemberFactRevisionDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDeletedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
)
from src.domain.policies.member_revision import MemberRevisionPolicy
from src.domain.values.member.base import MemberObservation, MemberRoles
from src.domain.values.role import RoleDiscordIdValue

if TYPE_CHECKING:
    from src.domain.aggregates.member.base import GuildMemberAggregate
    from src.domain.entities.member import MemberFact


class MemberObservationPolicy:
    @staticmethod
    def accepts(
        member: GuildMemberAggregate,
        event: GuildMemberDomainEvent,
    ) -> bool:
        same_observation = member.last_observation == event.observation

        if same_observation and event.aggregate_version.value > 0:
            return False

        if isinstance(event, GuildMemberOpeningDomainEvent):
            return member.membership_id is None and not same_observation

        if isinstance(event, MemberFactTimeConfirmedDomainEvent):
            return (
                event.fact_id != member.membership_id
                or event.occurred_at != member.joined_at
            )

        if isinstance(event, MemberFactRevisionDomainEvent):
            return event.aggregate_version.value == 0

        if member.membership_id != event.membership_id:
            raise MembershipConflictException()

        if isinstance(event, EmptyRolesDiscoveredDomainEvent):
            return member.roles is None

        if isinstance(event, MemberRoleDomainEvent):
            active = member.roles is not None and event.role_id in member.roles.ids

            if isinstance(event, MemberRoleDeletedDomainEvent):
                return active

            if same_observation:
                adding = isinstance(
                    event,
                    (MemberRoleAssignedDomainEvent, MemberRoleDiscoveredDomainEvent),
                )

                return adding != active

        return True

    @staticmethod
    def should_confirm(
        member: GuildMemberAggregate,
        fact: MemberFact,
        observation: MemberObservation,
        occurred_at: datetime,
    ) -> bool:
        origin = fact.origin
        earliest, latest = fact.joined_at, fact.left_at

        if origin.id == origin.membership_id:
            earliest, latest = None, fact.first_other_at
        elif isinstance(origin, GuildMemberLeftDomainEvent):
            earliest, latest = fact.last_other_at, None

        if (
            origin.aggregate_id != member.id
            or origin.observation.key != member.key
            or origin.id != fact.id.value
            or isinstance(
                origin,
                (
                    MemberRoleDiscoveredDomainEvent,
                    MemberRoleEndedWithMembershipDomainEvent,
                ),
            )
            or observation.observation_id == origin.observation.observation_id
            or (earliest is not None and occurred_at < earliest)
            or (latest is not None and occurred_at > latest)
        ):
            raise InvalidFactRevisionException()

        MemberRevisionPolicy.validate_bounds(origin, occurred_at)

        return occurred_at != fact.occurred_at

    @staticmethod
    def should_confirm_join(
        member: GuildMemberAggregate,
        joined_at: datetime,
    ) -> bool:
        if member.joined_at == joined_at:
            return False

        if (
            member.joined_at is not None
            or member.opened_at is None
            or joined_at > member.opened_at
        ):
            raise MembershipConflictException()

        return True

    @staticmethod
    def role_changes(
        current: MemberRoles | None,
        observed: MemberRoles,
    ) -> tuple[list[RoleDiscordIdValue], list[RoleDiscordIdValue]]:
        previous = current.ids if current is not None else frozenset()
        removed = sorted(previous - observed.ids, key=lambda role: role.value)
        added = sorted(observed.ids - previous, key=lambda role: role.value)

        return removed, added
