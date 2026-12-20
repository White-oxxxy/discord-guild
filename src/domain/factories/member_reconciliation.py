from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TypedDict
from uuid import UUID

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
from src.domain.values.entity import EntityIdValue
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import MemberJoinEvidence


class ReconciliationEventContext(TypedDict):
    aggregate_id: EntityIdValue
    key: MemberKey
    decision_id: UUID
    decided_at: datetime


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
        joins: Sequence[MemberJoinEvidence] = (),
    ) -> MemberReconciliationFinishedDomainEvent | None:
        if review.key is None or review.decision_id is None:
            raise ReconciliationConflictException()

        assessment = self._policy.assess(review, history, joins=joins)

        if assessment is EvidenceVerdict.PENDING:
            return None

        context: ReconciliationEventContext = {
            "aggregate_id": review.id,
            "key": review.key,
            "decision_id": review.decision_id,
            "decided_at": decided_at,
        }

        match assessment:
            case EvidenceVerdict.ACCEPTED:
                return MemberReconciliationAcceptedDomainEvent(**context)

            case EvidenceVerdict.UNCHANGED:
                return MemberReconciliationUnchangedDomainEvent(**context)

            case RejectionReason():
                return MemberReconciliationRejectedDomainEvent(
                    **context,
                    reason=assessment.value,
                )

            case _:
                raise ReconciliationConflictException()
