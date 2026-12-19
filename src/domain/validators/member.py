from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

from src.domain.aggregates.member.exception import (
    InvalidFactRevisionException,
    InvalidMemberEventException,
    InvalidMemberPresenceException,
    InvalidRoleChangeException,
    MemberObservationConflictException,
    MembershipConflictException,
    MemberStreamMismatchException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    EmptyRolesDiscoveredDomainEvent,
    GuildMemberDiscoveredDomainEvent,
    GuildMemberDomainEvent,
    GuildMemberFactDomainEvent,
    GuildMemberJoinedDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberProfileChangedDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDeletedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.validators.values import require_position, require_utc, require_uuid
from src.domain.values.member.base import MemberKey, MemberObservation, MemberRoles
from src.domain.values.profile.base import MemberProfile
from src.domain.values.role import RoleDiscordIdValue

if TYPE_CHECKING:
    from src.domain.aggregates.member.base import GuildMemberAggregate


def validate_key(
    key: MemberKey | None,
    observation: MemberObservation,
) -> None:
    if not isinstance(observation, MemberObservation) or (
        key is not None and observation.key != key
    ):
        raise MemberStreamMismatchException()


def validate_presence(
    joined: bool,
    joined_at: datetime | None,
    roles: MemberRoles | None,
) -> None:
    if type(joined) is not bool or (
        roles is not None and not isinstance(roles, MemberRoles)
    ):
        raise InvalidMemberPresenceException()

    if joined_at is not None:
        require_utc(joined_at)


class MemberHistoryValidator:
    @staticmethod
    def validate_observation(
        member: GuildMemberAggregate,
        evidence: MemberObservation,
    ) -> None:
        validate_key(member.key, evidence)

        last = member.last_observation
        if last is None or evidence == last:
            return

        if (
            last.observation_id == evidence.observation_id
            or evidence.position <= last.position
        ):
            raise MemberObservationConflictException()

    @staticmethod
    def validate_event(
        member: GuildMemberAggregate,
        event: GuildMemberDomainEvent,
    ) -> None:
        MemberHistoryValidator.validate_observation(member, event.observation)
        require_uuid(event.membership_id)

        if isinstance(event, MemberFactTimeConfirmedDomainEvent):
            require_uuid(event.fact_id)
            require_position(event.revision, minimum=2)
            require_utc(event.occurred_at)

            if member.last_observation is None or (
                event.fact_id == member.membership_id
                and event.membership_id != member.membership_id
            ):
                raise InvalidFactRevisionException()

            return

        if (
            isinstance(event, GuildMemberFactDomainEvent)
            and event.occurred_at is not None
        ):
            require_utc(event.occurred_at)

            if isinstance(
                event,
                (GuildMemberDiscoveredDomainEvent, MemberRoleDiscoveredDomainEvent),
            ):
                raise InvalidMemberEventException()

        if isinstance(
            event,
            (GuildMemberJoinedDomainEvent, GuildMemberDiscoveredDomainEvent),
        ):
            if member.membership_id is not None or event.membership_id != event.id:
                raise MembershipConflictException()

            return

        if event.membership_id != member.membership_id:
            raise MembershipConflictException()

        match event:
            case GuildMemberProfileChangedDomainEvent():
                if not isinstance(event.profile, MemberProfile):
                    raise InvalidMemberEventException()

                if event.occurred_at is not None:
                    require_utc(event.occurred_at)

            case GuildMemberLeftDomainEvent():
                if member.roles is not None and member.roles.ids:
                    raise InvalidRoleChangeException()

            case EmptyRolesDiscoveredDomainEvent():
                if member.roles is not None:
                    raise InvalidRoleChangeException()

            case MemberRoleDomainEvent():
                MemberHistoryValidator.validate_role(member, event)

            case _:
                raise InvalidMemberEventException()

    @staticmethod
    def validate_role(
        member: GuildMemberAggregate,
        event: MemberRoleDomainEvent,
    ) -> None:
        if not isinstance(event.role_id, RoleDiscordIdValue):
            raise InvalidRoleChangeException()

        current = member.roles
        active = current is not None and event.role_id in current.ids

        match event:
            case MemberRoleDiscoveredDomainEvent():
                if active or (
                    current is not None and member.last_observation != event.observation
                ):
                    raise InvalidRoleChangeException()

            case MemberRoleAssignedDomainEvent():
                if active or current is None:
                    raise InvalidRoleChangeException()

            case (
                MemberRoleRemovedDomainEvent()
                | MemberRoleDeletedDomainEvent()
                | MemberRoleEndedWithMembershipDomainEvent()
            ):
                if not active:
                    raise InvalidRoleChangeException()

            case _:
                raise InvalidMemberEventException()

    @staticmethod
    def validate_references(events: Sequence[DomainEvent]) -> None:
        targets = {
            e.fact_id
            for e in events
            if isinstance(e, MemberFactTimeConfirmedDomainEvent)
        }

        if not targets:
            return

        revisions: dict[UUID, tuple[UUID, int, datetime | None, UUID]] = {}

        for event in sorted(events, key=lambda event: event.aggregate_version):
            if isinstance(event, GuildMemberFactDomainEvent) and event.id in targets:
                if isinstance(event, MemberRoleDiscoveredDomainEvent):
                    raise InvalidFactRevisionException()

                revisions[event.id] = (
                    event.membership_id,
                    1,
                    event.occurred_at,
                    event.observation.observation_id,
                )
            elif isinstance(event, MemberFactTimeConfirmedDomainEvent):
                previous = revisions.get(event.fact_id)
                if previous is None:
                    raise InvalidFactRevisionException()

                period, revision, occurred_at, evidence = previous

                if (
                    period != event.membership_id
                    or revision + 1 != event.revision
                    or occurred_at == event.occurred_at
                    or evidence == event.observation.observation_id
                ):
                    raise InvalidFactRevisionException()

                revisions[event.fact_id] = (
                    period,
                    event.revision,
                    event.occurred_at,
                    event.observation.observation_id,
                )
