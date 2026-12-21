from collections import deque
from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDiscoveredDomainEvent,
    GuildMemberDomainEvent,
    GuildMemberFactDomainEvent,
    GuildMemberLeftDomainEvent,
    MemberFactCorrectedDomainEvent,
    MemberFactRevisionDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberJoinRecoveredDomainEvent,
    MemberRoleCorrectedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleEndingTimeConfirmedDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipCorrectedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.policies.member_revision import MemberRevisionPolicy
from src.domain.values.member.base import MemberObservation, Source


class MemberRevisionValidator:
    def __init__(
        self,
        history: Sequence[DomainEvent],
        *,
        targets: set[UUID] | None = None,
        stored_version: int = 0,
    ) -> None:
        self.active: dict[UUID, GuildMemberFactDomainEvent] = {}
        self.times: dict[UUID, datetime] = {}
        self.time_sources: dict[UUID, GuildMemberDomainEvent] = {}
        self._departure_sources: dict[UUID, UUID] = {}
        self._versions: dict[UUID, int] = {}
        self._evidence: set[tuple[UUID, UUID]] = set()
        self._observations: set[UUID] = set()
        self._pending: deque[
            tuple[UUID, MemberObservation, datetime | None, UUID | None]
        ] = deque()

        for event in sorted(history, key=lambda event: event.aggregate_version):
            if isinstance(event, MemberFactRevisionDomainEvent):
                self.validate(
                    event, stored=0 < event.aggregate_version.value <= stored_version
                )
                continue

            self.ensure_complete()

            if isinstance(event, GuildMemberDomainEvent) and targets is None:
                self._observations.add(event.observation.observation_id)

            if isinstance(event, GuildMemberFactDomainEvent):
                if targets is not None and event.id not in targets:
                    continue

                self.active[event.id] = event
                self._versions[event.id] = 1
                self._evidence.add((event.id, event.observation.observation_id))

                if event.occurred_at is not None:
                    self.times[event.id] = event.occurred_at
                    self.time_sources[event.id] = event

        self.ensure_complete()

    def ensure_complete(self) -> None:
        if self._pending:
            raise InvalidFactRevisionException()

    def origin(self, fact_id: UUID) -> GuildMemberFactDomainEvent:
        origin = self.active.get(fact_id)

        if origin is None:
            raise InvalidFactRevisionException()

        return origin

    def next_revision(self, fact_id: UUID) -> int:
        return self._versions[fact_id] + 1

    def validate(
        self,
        event: MemberFactRevisionDomainEvent,
        *,
        stored: bool = False,
    ) -> None:
        origin = self.origin(event.fact_id)
        evidence = event.fact_id, event.observation.observation_id

        if (
            event.aggregate_id != origin.aggregate_id
            or event.observation.key != origin.observation.key
            or event.membership_id != origin.membership_id
            or event.revision != self.next_revision(event.fact_id)
            or event.revision >= 2**32
            or evidence in self._evidence
        ):
            raise InvalidFactRevisionException()

        self.validate_target(event, origin)

        if isinstance(
            event, (MemberFactTimeConfirmedDomainEvent, MemberFactCorrectedDomainEvent)
        ):
            MemberRevisionPolicy.validate_bounds(origin, event.occurred_at)

            if self.times.get(event.fact_id) == event.occurred_at:
                raise InvalidFactRevisionException()

            if isinstance(event, MemberFactCorrectedDomainEvent):
                self._correct(event, origin)
            else:
                self.ensure_complete()

                if not stored:
                    self._validate_confirmation(origin)

                self._departure_sources.pop(event.fact_id, None)

            self.times[event.fact_id] = event.occurred_at
            self.time_sources[event.fact_id] = event

        elif isinstance(event, MemberFactTimeRevokedDomainEvent):
            self._revoke_time(event)

        else:
            self._retract(event, origin)

        self._versions[event.fact_id] = event.revision
        self._evidence.add(evidence)
        self._observations.add(event.observation.observation_id)

    def _validate_confirmation(self, origin: GuildMemberFactDomainEvent) -> None:
        if isinstance(origin, MemberRoleEndedWithMembershipDomainEvent):
            raise InvalidFactRevisionException()

        if isinstance(origin, GuildMemberLeftDomainEvent) and any(
            isinstance(fact, MemberRoleEndedWithMembershipDomainEvent)
            and fact.membership_id == origin.membership_id
            for fact in self.active.values()
        ):
            raise InvalidFactRevisionException()

    @staticmethod
    def validate_target(
        event: MemberFactRevisionDomainEvent,
        origin: GuildMemberFactDomainEvent,
    ) -> None:
        match event:
            case MemberFactTimeRevokedDomainEvent():
                return

            case MemberFactTimeConfirmedDomainEvent():
                if isinstance(origin, MemberRoleDiscoveredDomainEvent) or (
                    isinstance(event, MemberJoinRecoveredDomainEvent)
                    and not isinstance(origin, GuildMemberDiscoveredDomainEvent)
                ):
                    raise InvalidFactRevisionException()

            case MemberRoleEndingTimeConfirmedDomainEvent():
                if not isinstance(origin, MemberRoleEndedWithMembershipDomainEvent):
                    raise InvalidFactRevisionException()

            case MemberRoleCorrectedDomainEvent() | MemberRoleRetractedDomainEvent():
                if not isinstance(origin, MemberRoleDomainEvent):
                    raise InvalidFactRevisionException()

            case MembershipCorrectedDomainEvent() | MembershipRetractedDomainEvent():
                if isinstance(origin, MemberRoleDomainEvent):
                    raise InvalidFactRevisionException()

            case _:
                raise InvalidFactRevisionException()

    def _correct(
        self,
        event: MemberFactCorrectedDomainEvent,
        origin: GuildMemberFactDomainEvent,
    ) -> None:
        if event.occurred_at > event.observation.observed_at:
            raise InvalidFactRevisionException()

        departure_id = (
            event.departure_fact_id
            if isinstance(event, MemberRoleEndingTimeConfirmedDomainEvent)
            else None
        )

        if not self._pending:
            group: Sequence[GuildMemberFactDomainEvent]

            if isinstance(event, MemberRoleEndingTimeConfirmedDomainEvent):
                if (
                    event.observation.source != Source.RECONCILIATION
                    or event.observation.observation_id in self._observations
                ):
                    raise InvalidFactRevisionException()

                origin = self.origin(event.departure_fact_id)
                group = MemberRevisionPolicy.missing_role_endings(
                    self.active.values(), origin, self.times, event.occurred_at
                )
            else:
                group = MemberRevisionPolicy.correction(
                    self.active.values(), origin, self.times, event.occurred_at
                )

            if not group:
                raise InvalidFactRevisionException()

            MemberRevisionPolicy.validate_time(
                self.active.values(), self.times, origin, event.occurred_at
            )

            if isinstance(origin, GuildMemberLeftDomainEvent):
                source_id = (
                    self.time_sources[origin.id].id if departure_id else event.id
                )

                for fact in group:
                    if isinstance(fact, MemberRoleEndedWithMembershipDomainEvent):
                        self._departure_sources[fact.id] = source_id

            self._pending.extend(
                (fact.id, event.observation, event.occurred_at, departure_id)
                for fact in group
            )

        if self._pending[0] != (
            event.fact_id,
            event.observation,
            event.occurred_at,
            departure_id,
        ):
            raise InvalidFactRevisionException()

        self._pending.popleft()

    def revocation_targets(
        self,
        fact_id: UUID,
        time_event_id: UUID,
    ) -> list[GuildMemberFactDomainEvent]:
        origin = self.origin(fact_id)
        source = self.time_sources.get(fact_id)

        if (
            source is None
            or source.id != time_event_id
            or isinstance(origin, MemberRoleEndedWithMembershipDomainEvent)
        ):
            raise InvalidFactRevisionException()

        group = [origin]

        if isinstance(origin, GuildMemberLeftDomainEvent):
            group.extend(
                fact
                for fact in self.active.values()
                if self._departure_sources.get(fact.id) == time_event_id
            )

        return group

    def _revoke_time(self, event: MemberFactTimeRevokedDomainEvent) -> None:
        if not self._pending:
            if (
                event.observation.source != Source.RECONCILIATION
                or event.observation.observation_id in self._observations
            ):
                raise InvalidFactRevisionException()

            group = self.revocation_targets(event.fact_id, event.time_event_id)
            self._pending.extend(
                (fact.id, event.observation, None, self.time_sources[fact.id].id)
                for fact in group
            )

        if self._pending[0] != (
            event.fact_id,
            event.observation,
            None,
            event.time_event_id,
        ):
            raise InvalidFactRevisionException()

        self._pending.popleft()
        del self.times[event.fact_id]
        del self.time_sources[event.fact_id]
        self._departure_sources.pop(event.fact_id, None)

    def _retract(
        self,
        event: MemberFactRevisionDomainEvent,
        origin: GuildMemberFactDomainEvent,
    ) -> None:
        if not self._pending:
            group = MemberRevisionPolicy.retraction(self.active.values(), origin)
            self._pending.extend(
                (fact.id, event.observation, None, None) for fact in group
            )

        if self._pending[0] != (event.fact_id, event.observation, None, None):
            raise InvalidFactRevisionException()

        self._pending.popleft()
        del self.active[event.fact_id]
