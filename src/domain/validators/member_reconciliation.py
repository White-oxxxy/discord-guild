from collections.abc import Sequence
from typing import TYPE_CHECKING
from uuid import UUID

from src.domain.aggregates.member_reconciliation.exception import (
    InvalidReconciliationEventException,
    ReconciliationConflictException,
)
from src.domain.validators.values import non_blank, require_utc, require_uuid
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.exception import InvalidRevisionProposalException

if TYPE_CHECKING:
    from src.domain.aggregates.member_reconciliation.base import (
        MemberReconciliationAggregate,
    )
    from src.domain.event.base import DomainEvent
    from src.domain.event.member_reconciliation import (
        MemberReconciliationFinishedDomainEvent,
    )
    from src.domain.values.member.base import MemberKey
    from src.domain.values.member.reconciliation import (
        MemberJoinEvidence,
        MemberReconciliationReference,
        MemberRevisionProposal,
        MemberTimeSupport,
    )


class MemberReconciliationValidator:
    @staticmethod
    def validate_reference(reference: MemberReconciliationReference) -> None:
        require_uuid(reference.decision_id)
        require_uuid(reference.result_event_id)
        require_uuid(reference.trigger_event_id)

    @staticmethod
    def validate_proposal(proposal: MemberRevisionProposal) -> None:
        from src.domain.values.member.reconciliation import RevisionAction

        require_uuid(proposal.fact_id)

        if (
            not isinstance(proposal.expected_version, AggregateVersion)
            or proposal.expected_version.value == 0
            or not isinstance(proposal.action, RevisionAction)
            or not isinstance(proposal.evidence_ids, frozenset)
            or not proposal.evidence_ids
        ):
            raise InvalidRevisionProposalException()

        for identity in proposal.evidence_ids:
            require_uuid(identity)

        if proposal.action is RevisionAction.RETRACT:
            if proposal.occurred_at is not None:
                raise InvalidRevisionProposalException()

            return

        if proposal.occurred_at is None:
            raise InvalidRevisionProposalException()

        require_utc(proposal.occurred_at)

    @staticmethod
    def validate_support(support: MemberTimeSupport) -> None:
        from src.domain.values.member.exception import InvalidMemberTimeSupportException

        require_uuid(support.observation_id)

        if (
            not isinstance(support.fact_ids, frozenset)
            or not support.fact_ids
            or (support.original_observation_id is None)
            == (support.departure_time_event_id is None)
        ):
            raise InvalidMemberTimeSupportException()

        for identity in support.fact_ids:
            require_uuid(identity)

        require_uuid(support.original_observation_id or support.departure_time_event_id)

    @staticmethod
    def validate_result(
        proposal: MemberRevisionProposal,
        evidence_ids: frozenset[UUID],
        event: MemberReconciliationFinishedDomainEvent,
    ) -> None:
        from src.domain.event.member_reconciliation import (
            MemberReconciliationAcceptedDomainEvent,
            MemberReconciliationRejectedDomainEvent,
        )
        from src.domain.values.member.reconciliation import RevisionAction

        require_utc(event.decided_at)

        if isinstance(event, MemberReconciliationRejectedDomainEvent):
            if not non_blank(event.reason):
                raise InvalidReconciliationEventException()

            return

        if proposal.occurred_at is not None and proposal.occurred_at > event.decided_at:
            raise InvalidReconciliationEventException()

        if not isinstance(event, MemberReconciliationAcceptedDomainEvent):
            return

        supports = event.supports

        if supports is None:
            return

        cited = {support.observation_id for support in supports}

        if not supports or len(cited) != len(supports) or not cited <= evidence_ids:
            raise InvalidReconciliationEventException()

        if proposal.action is RevisionAction.COMPLETE_ROLE_ENDINGS:
            if len(supports) != 1:
                raise InvalidReconciliationEventException()

            (departure,) = supports

            if departure.departure_time_event_id is None or departure.fact_ids != {
                proposal.fact_id
            }:
                raise InvalidReconciliationEventException()

        elif proposal.action is not RevisionAction.CORRECT or any(
            support.original_observation_id is None for support in supports
        ):
            raise InvalidReconciliationEventException()

    @staticmethod
    def validate_join_evidence(evidence: MemberJoinEvidence) -> None:
        from src.domain.values.member.base import MemberObservation, Source
        from src.domain.values.member.exception import InvalidJoinEvidenceException

        require_utc(evidence.joined_at)

        if (
            not isinstance(evidence.observation, MemberObservation)
            or evidence.observation.source is Source.AUDIT
            or evidence.joined_at > evidence.observation.observed_at
        ):
            raise InvalidJoinEvidenceException()

    def validate_review_context(
        self,
        review: MemberReconciliationAggregate,
        history: Sequence[DomainEvent],
        joins: Sequence[MemberJoinEvidence],
    ) -> MemberRevisionProposal:
        proposal = review.proposal

        if (
            proposal is None
            or review.key is None
            or review.result is not None
            or len(history) != proposal.expected_version.value
        ):
            raise ReconciliationConflictException()

        for evidence in joins:
            if (
                evidence.observation.key != review.key
                or evidence.observation.observation_id not in review.evidence_ids
            ):
                raise ReconciliationConflictException()

        self.validate_history(history, review.key)

        return proposal

    @staticmethod
    def validate_history(history: Sequence[DomainEvent], key: MemberKey) -> None:
        from src.domain.event.member import GuildMemberDomainEvent

        for version, event in enumerate(history, 1):
            if (
                not isinstance(event, GuildMemberDomainEvent)
                or event.aggregate_id != history[0].aggregate_id
                or event.aggregate_version.value != version
                or event.observation.key != key
            ):
                raise ReconciliationConflictException()
