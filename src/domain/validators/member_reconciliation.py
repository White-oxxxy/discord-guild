from collections.abc import Sequence
from typing import TYPE_CHECKING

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
    from src.domain.values.member.reconciliation import (
        MemberJoinEvidence,
        MemberRevisionProposal,
    )


class MemberReconciliationValidator:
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
    def validate_result(
        proposal: MemberRevisionProposal,
        event: MemberReconciliationFinishedDomainEvent,
    ) -> None:
        from src.domain.event.member_reconciliation import (
            MemberReconciliationRejectedDomainEvent,
        )

        require_utc(event.decided_at)

        if isinstance(event, MemberReconciliationRejectedDomainEvent):
            if not non_blank(event.reason):
                raise InvalidReconciliationEventException()

            return

        if proposal.occurred_at is not None and proposal.occurred_at > event.decided_at:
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
        from src.domain.event.member import GuildMemberDomainEvent

        proposal = review.proposal

        if (
            proposal is None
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

        for version, event in enumerate(history, 1):
            if (
                not isinstance(event, GuildMemberDomainEvent)
                or event.aggregate_id != history[0].aggregate_id
                or event.aggregate_version.value != version
                or event.observation.key != review.key
            ):
                raise ReconciliationConflictException()

        return proposal
