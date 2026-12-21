from collections.abc import Iterable, Iterator
from datetime import datetime
from uuid import UUID

from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.event.member import (
    GuildMemberFactDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberOpeningDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
)


class MemberRevisionPolicy:
    @staticmethod
    def correction(
        active: Iterable[GuildMemberFactDomainEvent],
        origin: GuildMemberFactDomainEvent,
        times: dict[UUID, datetime],
        occurred_at: datetime,
    ) -> list[GuildMemberFactDomainEvent]:
        if isinstance(origin, MemberRoleEndedWithMembershipDomainEvent):
            raise InvalidFactRevisionException()

        if times.get(origin.id) == occurred_at:
            return []

        group = [origin]

        if isinstance(origin, GuildMemberLeftDomainEvent):
            group.extend(
                fact
                for fact in MemberRevisionPolicy._role_endings(active, origin)
                if times.get(fact.id) != occurred_at
            )

        return group

    @staticmethod
    def _role_endings(
        active: Iterable[GuildMemberFactDomainEvent],
        departure: GuildMemberLeftDomainEvent,
    ) -> Iterator[MemberRoleEndedWithMembershipDomainEvent]:
        for fact in active:
            if not isinstance(fact, MemberRoleEndedWithMembershipDomainEvent):
                continue

            if fact.membership_id != departure.membership_id:
                continue

            if fact.observation != departure.observation:
                raise InvalidFactRevisionException()

            yield fact

    @staticmethod
    def missing_role_endings(
        active: Iterable[GuildMemberFactDomainEvent],
        departure: GuildMemberFactDomainEvent,
        times: dict[UUID, datetime],
        occurred_at: datetime,
    ) -> list[MemberRoleEndedWithMembershipDomainEvent]:
        if (
            not isinstance(departure, GuildMemberLeftDomainEvent)
            or times.get(departure.id) != occurred_at
        ):
            raise InvalidFactRevisionException()

        missing: list[MemberRoleEndedWithMembershipDomainEvent] = []

        for fact in MemberRevisionPolicy._role_endings(active, departure):
            known = times.get(fact.id)

            if known is None:
                missing.append(fact)
            elif known != occurred_at:
                raise InvalidFactRevisionException()

        return missing

    @staticmethod
    def retraction(
        active: Iterable[GuildMemberFactDomainEvent],
        origin: GuildMemberFactDomainEvent,
    ) -> list[GuildMemberFactDomainEvent]:
        period = [fact for fact in active if fact.membership_id == origin.membership_id]

        if isinstance(origin, GuildMemberOpeningDomainEvent):
            if not period or not isinstance(period[-1], GuildMemberLeftDomainEvent):
                raise InvalidFactRevisionException()

            return period

        starts = (MemberRoleAssignedDomainEvent, MemberRoleDiscoveredDomainEvent)

        if not isinstance(origin, starts):
            raise InvalidFactRevisionException()

        for fact in period:
            if (
                not isinstance(fact, MemberRoleDomainEvent)
                or fact.role_id != origin.role_id
                or fact.aggregate_version <= origin.aggregate_version
            ):
                continue

            if isinstance(fact, starts):
                break

            return [origin, fact]

        raise InvalidFactRevisionException()

    @staticmethod
    def validate_bounds(
        origin: GuildMemberFactDomainEvent,
        occurred_at: datetime,
    ) -> None:
        start = origin.observation.last_confirmed_at
        end = origin.observation.first_conflicting_at

        if start is not None and occurred_at <= start:
            raise InvalidFactRevisionException()

        if end is not None and occurred_at > end:
            raise InvalidFactRevisionException()

    @staticmethod
    def validate_time(
        active: Iterable[GuildMemberFactDomainEvent],
        times: dict[UUID, datetime],
        origin: GuildMemberFactDomainEvent,
        occurred_at: datetime,
    ) -> None:
        if occurred_at > origin.observation.observed_at:
            raise InvalidFactRevisionException()

        for fact in active:
            if fact.id == origin.id:
                continue

            if (
                isinstance(origin, GuildMemberLeftDomainEvent)
                and isinstance(fact, MemberRoleEndedWithMembershipDomainEvent)
                and fact.membership_id == origin.membership_id
            ):
                continue

            if (
                isinstance(origin, MemberRoleDomainEvent)
                and isinstance(fact, MemberRoleDomainEvent)
                and fact.role_id != origin.role_id
            ):
                continue

            if (
                fact.membership_id == origin.membership_id
                and isinstance(fact, GuildMemberOpeningDomainEvent)
                and fact.id not in times
            ):
                continue

            boundary = times.get(fact.id, fact.observation.observed_at)

            if (
                fact.aggregate_version < origin.aggregate_version
                and occurred_at < boundary
            ):
                raise InvalidFactRevisionException()

            if (
                fact.aggregate_version > origin.aggregate_version
                and occurred_at > boundary
            ):
                raise InvalidFactRevisionException()
