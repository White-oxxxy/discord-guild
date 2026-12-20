from typing import TYPE_CHECKING

from src.domain.event.member_reconciliation import (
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
        case MemberReconciliationOpenedDomainEvent():
            return review.proposal == event.proposal

        case MemberReconciliationEvidenceAddedDomainEvent():
            return event.evidence_id in review.evidence_ids

        case MemberReconciliationFinishedDomainEvent():
            result = review.result

            if (
                result is None
                or type(result) is not type(event)
                or result.decided_at != event.decided_at
            ):
                return False

            if isinstance(event, MemberReconciliationRejectedDomainEvent):
                return (
                    isinstance(result, MemberReconciliationRejectedDomainEvent)
                    and result.reason == event.reason
                )

            return True

        case _:
            return False
