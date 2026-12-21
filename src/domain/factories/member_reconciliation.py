from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TypedDict
from uuid import UUID

from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    ReconciliationConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationFinishedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
    MemberReconciliationUnchangedDomainEvent,
)
from src.domain.policies.member_evidence import (
    EvidenceVerdict,
    MemberEvidencePolicy,
    RejectionReason,
)
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import RevisionAction


class ReconciliationEventContext(TypedDict):
    aggregate_id: EntityIdValue
    key: MemberKey
    decision_id: UUID
    decided_at: datetime
    review_version: AggregateVersion
    evidence_version: AggregateVersion
    member_version: AggregateVersion


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberReconciliationEventFactory:
    _policy: MemberEvidencePolicy

    def reevaluate(
        self,
        review_history: list[DomainEvent],
        history: Sequence[DomainEvent],
        *,
        stream: MemberEvidenceAggregate,
        decided_at: datetime,
    ) -> list[DomainEvent]:
        review = MemberReconciliationAggregate.rehydrate(review_history)
        opened = review_history[0]

        if (
            review.result is not None
            or not isinstance(opened, MemberReassessmentOpenedDomainEvent)
            or opened.proposal.action is not RevisionAction.CORRECT
        ):
            return []

        confirmations = self._policy.late_confirmations(opened, history, stream)

        if not confirmations:
            return []

        for identity in sorted(confirmations - review.evidence_ids):
            review.observe(
                MemberReconciliationEvidenceAddedDomainEvent(
                    aggregate_id=review.id,
                    key=opened.key,
                    decision_id=opened.decision_id,
                    evidence_id=identity,
                )
            )

        result = self.from_evidence(
            review,
            history,
            stream=stream,
            decided_at=decided_at,
            expected_review_version=review.current_version,
            expected_evidence_version=stream.current_version,
        )

        if result is None or isinstance(
            result, MemberReconciliationRejectedDomainEvent
        ):
            return []

        review.observe(result)

        return review.pull_events()

    def from_evidence(
        self,
        review: MemberReconciliationAggregate,
        history: Sequence[DomainEvent],
        *,
        decided_at: datetime,
        stream: MemberEvidenceAggregate,
        expected_review_version: AggregateVersion,
        expected_evidence_version: AggregateVersion,
    ) -> MemberReconciliationFinishedDomainEvent | None:
        if (
            review.key is None
            or review.decision_id is None
            or review.current_version != expected_review_version
            or stream.current_version != expected_evidence_version
            or (stream.key is not None and stream.key != review.key)
        ):
            raise ReconciliationConflictException()

        assessment = self._policy.assess(review, history, stream=stream)

        if assessment is EvidenceVerdict.PENDING:
            return None

        context: ReconciliationEventContext = {
            "aggregate_id": review.id,
            "key": review.key,
            "decision_id": review.decision_id,
            "decided_at": decided_at,
            "review_version": review.current_version,
            "evidence_version": stream.current_version,
            "member_version": AggregateVersion(len(history)),
        }

        match assessment:
            case frozenset():
                return MemberReconciliationAcceptedDomainEvent(
                    **context, supports=assessment
                )

            case EvidenceVerdict.UNCHANGED:
                return MemberReconciliationUnchangedDomainEvent(**context)

            case RejectionReason():
                return MemberReconciliationRejectedDomainEvent(
                    **context,
                    reason=assessment.value,
                )

            case _:
                raise ReconciliationConflictException()
