from typing import TYPE_CHECKING

from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReassessmentTriggeredDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationFinishedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
)

if TYPE_CHECKING:
    from src.domain.aggregates.member_reconciliation.base import (
        MemberReconciliationAggregate,
    )


def is_repeat(
    review: MemberReconciliationAggregate,
    event: MemberReconciliationDomainEvent,
) -> bool:
    match event:
        case MemberReassessmentOpenedDomainEvent():
            return (
                review.proposal == event.proposal
                and review.reference == event.reference
            )

        case MemberReconciliationOpenedDomainEvent():
            return review.reference is None and review.proposal == event.proposal

        case MemberReassessmentTriggeredDomainEvent():
            return event.reference.trigger_event_id in review.trigger_ids

        case MemberReconciliationEvidenceAddedDomainEvent():
            return event.evidence_id in review.evidence_ids

        case MemberReconciliationFinishedDomainEvent():
            result = review.result

            if (
                result is None
                or type(result) is not type(event)
                or result.decided_at != event.decided_at
                or result.review_version != event.review_version
                or result.evidence_version != event.evidence_version
                or result.member_version != event.member_version
            ):
                return False

            if isinstance(event, MemberReconciliationAcceptedDomainEvent):
                return (
                    isinstance(result, MemberReconciliationAcceptedDomainEvent)
                    and result.supports == event.supports
                )

            if isinstance(event, MemberReconciliationRejectedDomainEvent):
                return (
                    isinstance(result, MemberReconciliationRejectedDomainEvent)
                    and result.reason == event.reason
                )

            return True

        case _:
            return False
