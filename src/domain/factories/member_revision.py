from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    MemberFactCorrectedDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberRoleCorrectedDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndingTimeConfirmedDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipCorrectedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.policies.member_revision import MemberRevisionPolicy
from src.domain.validators.member_revision import MemberRevisionValidator
from src.domain.values.member.base import MemberObservation


class MemberRevisionFactory:
    @staticmethod
    def correction(
        history: Sequence[DomainEvent],
        fact_id: UUID,
        observation: MemberObservation,
        *,
        occurred_at: datetime,
    ) -> MemberFactCorrectedDomainEvent | None:
        events = MemberRevisionFactory.corrections(
            history, fact_id, observation, occurred_at=occurred_at
        )

        if len(events) > 1:
            raise InvalidFactRevisionException()

        return events[0] if events else None

    @staticmethod
    def corrections(
        history: Sequence[DomainEvent],
        fact_id: UUID,
        observation: MemberObservation,
        *,
        occurred_at: datetime,
    ) -> list[MemberFactCorrectedDomainEvent]:
        revisions = MemberRevisionValidator(history, stored_version=len(history))
        origin = revisions.origin(fact_id)
        group = MemberRevisionPolicy.correction(
            revisions.active.values(), origin, revisions.times, occurred_at
        )
        events: list[MemberFactCorrectedDomainEvent] = []

        for fact in group:
            event_type = (
                MemberRoleCorrectedDomainEvent
                if isinstance(fact, MemberRoleDomainEvent)
                else MembershipCorrectedDomainEvent
            )
            event = event_type(
                aggregate_id=fact.aggregate_id,
                membership_id=fact.membership_id,
                observation=observation,
                fact_id=fact.id,
                revision=revisions.next_revision(fact.id),
                occurred_at=occurred_at,
            )
            revisions.validate(event)
            events.append(event)

        revisions.ensure_complete()

        return events

    @staticmethod
    def complete_role_endings(
        history: Sequence[DomainEvent],
        departure_fact_id: UUID,
        observation: MemberObservation,
        *,
        occurred_at: datetime,
    ) -> list[MemberRoleEndingTimeConfirmedDomainEvent]:
        revisions = MemberRevisionValidator(history, stored_version=len(history))
        departure = revisions.origin(departure_fact_id)
        missing = MemberRevisionPolicy.missing_role_endings(
            revisions.active.values(), departure, revisions.times, occurred_at
        )
        events: list[MemberRoleEndingTimeConfirmedDomainEvent] = []

        for ending in missing:
            event = MemberRoleEndingTimeConfirmedDomainEvent(
                aggregate_id=ending.aggregate_id,
                membership_id=ending.membership_id,
                observation=observation,
                fact_id=ending.id,
                departure_fact_id=departure_fact_id,
                revision=revisions.next_revision(ending.id),
                occurred_at=occurred_at,
            )
            revisions.validate(event)
            events.append(event)

        revisions.ensure_complete()

        return events

    @staticmethod
    def revoke_time(
        history: Sequence[DomainEvent],
        fact_id: UUID,
        observation: MemberObservation,
        *,
        time_event_id: UUID,
    ) -> list[MemberFactTimeRevokedDomainEvent]:
        revisions = MemberRevisionValidator(history, stored_version=len(history))
        group = revisions.revocation_targets(fact_id, time_event_id)
        events: list[MemberFactTimeRevokedDomainEvent] = []

        for fact in group:
            event = MemberFactTimeRevokedDomainEvent(
                aggregate_id=fact.aggregate_id,
                membership_id=fact.membership_id,
                observation=observation,
                fact_id=fact.id,
                revision=revisions.next_revision(fact.id),
                time_event_id=revisions.time_sources[fact.id].id,
            )
            revisions.validate(event)
            events.append(event)

        revisions.ensure_complete()

        return events

    @staticmethod
    def retraction(
        history: Sequence[DomainEvent],
        fact_id: UUID,
        observation: MemberObservation,
    ) -> list[MembershipRetractedDomainEvent | MemberRoleRetractedDomainEvent]:
        revisions = MemberRevisionValidator(history, stored_version=len(history))
        origin = revisions.origin(fact_id)
        group = MemberRevisionPolicy.retraction(revisions.active.values(), origin)
        events: list[
            MembershipRetractedDomainEvent | MemberRoleRetractedDomainEvent
        ] = []

        for fact in group:
            event_type = (
                MemberRoleRetractedDomainEvent
                if isinstance(fact, MemberRoleDomainEvent)
                else MembershipRetractedDomainEvent
            )
            event = event_type(
                aggregate_id=fact.aggregate_id,
                membership_id=fact.membership_id,
                observation=observation,
                fact_id=fact.id,
                revision=revisions.next_revision(fact.id),
            )
            revisions.validate(event)
            events.append(event)

        revisions.ensure_complete()

        return events
