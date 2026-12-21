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
    MemberReconciliationAcceptedDomainEvent,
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


class ReconciliationEventContext(TypedDict):
    aggregate_id: EntityIdValue
    key: MemberKey
    decision_id: UUID
    decided_at: datetime
    review_version: AggregateVersion
    evidence_version: AggregateVersion


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberReconciliationEventFactory:
    _policy: MemberEvidencePolicy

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
