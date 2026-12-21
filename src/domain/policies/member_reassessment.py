from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    ReconciliationConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberFactDomainEvent,
    GuildMemberOpeningDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipCorrectedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
)
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.domain.validators.member_revision import MemberRevisionValidator
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import Source
from src.domain.values.member.reconciliation import (
    MemberRevisionProposal,
    RevisionAction,
)


class ReassessmentVerdict(StrEnum):
    UNRELATED = "unrelated"
    KEEP = "keep"
    OBSOLETE = "obsolete"
    MANUAL = "manual"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class UnsupportedJoinTime:
    result: MemberReconciliationAcceptedDomainEvent
    opening: GuildMemberOpeningDomainEvent
    correction: MembershipCorrectedDomainEvent


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberReassessmentPolicy:
    _evidence: MemberEvidencePolicy

    def assess(
        self,
        review_history: list[DomainEvent],
        history: Sequence[DomainEvent],
        evidence_history: list[DomainEvent],
        *,
        trigger_event_id: UUID,
        expected_review_version: AggregateVersion,
        expected_member_version: AggregateVersion,
        expected_evidence_version: AggregateVersion,
    ) -> ReassessmentVerdict | UnsupportedJoinTime:
        if (
            not review_history
            or len(review_history) != expected_review_version.value
            or len(history) != expected_member_version.value
            or len(evidence_history) != expected_evidence_version.value
        ):
            raise ReconciliationConflictException()

        if any(
            event.aggregate_version.value != version
            for events in (review_history, evidence_history)
            for version, event in enumerate(events, 1)
        ):
            raise ReconciliationConflictException()

        review = MemberReconciliationAggregate.rehydrate(review_history)
        result = review.result
        proposal = review.proposal

        if (
            not isinstance(result, MemberReconciliationAcceptedDomainEvent)
            or proposal is None
            or review.key is None
            or result.evidence_version > expected_evidence_version
            or proposal.expected_version >= expected_member_version
        ):
            raise ReconciliationConflictException()

        MemberReconciliationValidator.validate_history(history, review.key)
        revisions = MemberRevisionValidator(history, stored_version=len(history))
        origin = revisions.active.get(proposal.fact_id)

        if proposal.action is not RevisionAction.CORRECT:
            return ReassessmentVerdict.MANUAL

        applied = history[proposal.expected_version.value]

        if (
            not isinstance(applied, MembershipCorrectedDomainEvent)
            or applied.fact_id != proposal.fact_id
            or applied.membership_id != proposal.fact_id
            or applied.observation.observation_id != result.id
            or applied.observation.source != Source.RECONCILIATION
            or applied.occurred_at != proposal.occurred_at
        ):
            raise ReconciliationConflictException()

        if result.supports is None or not result.evidence_version.value:
            return ReassessmentVerdict.MANUAL

        evidence = MemberEvidenceAggregate.rehydrate(evidence_history)

        if (
            evidence.key != review.key
            or evidence.current_version != expected_evidence_version
        ):
            raise ReconciliationConflictException()

        if not self._is_related(
            proposal, result, history, evidence_history, trigger_event_id
        ):
            return ReassessmentVerdict.UNRELATED

        if origin is None or revisions.time_sources.get(origin.id) != applied:
            return ReassessmentVerdict.OBSOLETE

        if not isinstance(origin, GuildMemberOpeningDomainEvent):
            raise ReconciliationConflictException()

        original = MemberEvidenceAggregate.rehydrate(
            evidence_history[: result.evidence_version.value]
        )
        pending = MemberReconciliationAggregate.rehydrate(review_history[:-1])
        supports = self._evidence.assess(
            pending, history[: proposal.expected_version.value], stream=original
        )

        if supports != result.supports:
            return ReassessmentVerdict.MANUAL

        observations = self._evidence.presence_observations(
            revisions.active.values(), origin.id
        )
        confirmations = (
            item
            for (_, period), item in evidence.confirmed.items()
            if period == origin.id
        )

        if any(
            item.joined_at == applied.occurred_at and item.observation in observations
            for item in (*evidence.active, *confirmations)
        ):
            return ReassessmentVerdict.KEEP

        return UnsupportedJoinTime(result=result, opening=origin, correction=applied)

    @staticmethod
    def _is_related(
        proposal: MemberRevisionProposal,
        result: MemberReconciliationAcceptedDomainEvent,
        history: Sequence[DomainEvent],
        evidence_history: Sequence[DomainEvent],
        trigger_event_id: UUID,
    ) -> bool:
        facts = {
            fact.id: fact.observation
            for fact in MemberEvidencePolicy.presence_facts(
                event
                for event in history
                if isinstance(event, GuildMemberFactDomainEvent)
            )
            if fact.membership_id == proposal.fact_id
        }
        observations = set(facts.values())
        identities: set[UUID] = set()

        for event in evidence_history:
            if isinstance(event, MemberEvidenceInvalidatedDomainEvent):
                if event.id == trigger_event_id:
                    return (
                        event.aggregate_version > result.evidence_version
                        and event.observation_id in identities
                    )

                continue

            if not isinstance(
                event,
                (MemberJoinTimeObservedDomainEvent, MemberPresenceConfirmedDomainEvent),
            ):
                continue

            if (
                event.evidence.joined_at != proposal.occurred_at
                or event.evidence.observation not in observations
            ):
                continue

            if isinstance(event, MemberPresenceConfirmedDomainEvent):
                if event.membership_id != proposal.fact_id:
                    continue

                identities.add(event.original_observation_id)

            identities.add(event.evidence.observation.observation_id)

        changes = history[proposal.expected_version.value + 1 :]

        for change in changes:
            if change.id != trigger_event_id:
                continue

            if not isinstance(
                change, (MemberRoleRetractedDomainEvent, MembershipRetractedDomainEvent)
            ):
                raise ReconciliationConflictException()

            if change.membership_id != proposal.fact_id:
                return False

            if (
                change.fact_id in facts
                and facts[change.fact_id].observation_id in identities
            ):
                return True

            return any(
                isinstance(event, MembershipRetractedDomainEvent)
                and event.fact_id == proposal.fact_id
                and event.observation == change.observation
                for event in changes
            )

        raise ReconciliationConflictException()
