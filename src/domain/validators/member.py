from collections.abc import Sequence
from typing import TYPE_CHECKING
from uuid import UUID

from src.domain.aggregates.member.exception import (
    InvalidFactRevisionException,
    InvalidMemberEventException,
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
    GuildMemberJoinedDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberProfileChangedDomainEvent,
    MemberFactRevisionDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberJoinRecoveredDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleCorrectedDomainEvent,
    MemberRoleDeletedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.validators.member_revision import MemberRevisionValidator
from src.domain.values.member.base import MemberObservation, Source
from src.domain.values.profile.base import MemberProfile
from src.domain.values.role import RoleDiscordIdValue

if TYPE_CHECKING:
    from src.domain.aggregates.member.base import GuildMemberAggregate


class MemberHistoryValidator:
    @staticmethod
    def validate_observation(
        member: GuildMemberAggregate,
        evidence: MemberObservation,
    ) -> None:
        if member.key is not None and member.key != evidence.key:
            raise MemberStreamMismatchException()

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
        last = member.last_observation

        if isinstance(event, MemberFactRevisionDomainEvent) and not isinstance(
            event, MemberFactTimeConfirmedDomainEvent
        ):
            if (
                last is None
                or event.observation.key != member.key
                or event.revision < 2
                or (
                    event.fact_id == member.membership_id
                    and event.membership_id != member.membership_id
                )
                or (
                    isinstance(event, MembershipRetractedDomainEvent)
                    and event.membership_id == member.membership_id
                )
                or (
                    isinstance(
                        event,
                        (
                            MemberRoleCorrectedDomainEvent,
                            MemberRoleRetractedDomainEvent,
                        ),
                    )
                    and event.fact_id == event.membership_id
                )
            ):
                raise InvalidFactRevisionException()

            return

        if (
            isinstance(event, MemberFactTimeConfirmedDomainEvent)
            and last is not None
            and event.observation.position < last.position
        ):
            MemberHistoryValidator.validate_late_join(member, event)
            return

        if isinstance(event, MemberJoinRecoveredDomainEvent):
            raise InvalidFactRevisionException()

        MemberHistoryValidator.validate_observation(member, event.observation)

        if isinstance(event, MemberFactTimeConfirmedDomainEvent):
            if member.last_observation is None or (
                event.fact_id == member.membership_id
                and event.membership_id != member.membership_id
            ):
                raise InvalidFactRevisionException()

            return

        if (
            isinstance(
                event,
                (GuildMemberDiscoveredDomainEvent, MemberRoleDiscoveredDomainEvent),
            )
            and event.occurred_at is not None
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
    def validate_late_join(
        member: GuildMemberAggregate,
        event: MemberFactTimeConfirmedDomainEvent,
    ) -> None:
        evidence = event.observation
        last = member.last_observation

        if evidence.key != member.key:
            raise MemberStreamMismatchException()

        if last is None or evidence.observation_id == last.observation_id:
            raise MemberObservationConflictException()

        if event.fact_id != event.membership_id or event.revision != 2:
            raise InvalidFactRevisionException()

        if event.membership_id == member.membership_id:
            if member.joined_at is not None:
                raise InvalidFactRevisionException()

            start, end = member.opened_position, last.position
            opened_at = member.opened_at
        else:
            period = member.unconfirmed_periods.get(event.membership_id)

            if period is None:
                raise InvalidFactRevisionException()

            start, end, opened_at = period

        if isinstance(event, MemberJoinRecoveredDomainEvent):
            if (
                evidence.source != Source.GATEWAY
                or start is None
                or evidence.position >= start
                or event.occurred_at > evidence.observed_at
            ):
                raise MemberObservationConflictException()

        elif start is None or not start < evidence.position < end:
            raise MemberObservationConflictException()

        if opened_at is None or event.occurred_at > opened_at:
            raise InvalidFactRevisionException()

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
    def validate_references(
        events: Sequence[DomainEvent],
        *,
        stored_version: int = 0,
    ) -> None:
        targets: set[UUID] = set()

        for event in events:
            if not isinstance(event, MemberFactRevisionDomainEvent):
                continue

            if (
                isinstance(event, MemberFactTimeConfirmedDomainEvent)
                and event.fact_id == event.membership_id
            ):
                targets.add(event.fact_id)
                continue

            MemberRevisionValidator(events, stored_version=stored_version)
            return

        if targets:
            MemberRevisionValidator(events, targets=targets)
