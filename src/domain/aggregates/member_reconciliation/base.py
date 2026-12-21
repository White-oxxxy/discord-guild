from dataclasses import dataclass, field
from typing import override
from uuid import UUID

from src.domain.aggregates.history.base import HistoryAggregate
from src.domain.aggregates.member_reconciliation.exception import (
    InvalidReconciliationEventException,
    ReconciliationConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReassessmentTriggeredDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationFinishedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
    MemberReconciliationUnchangedDomainEvent,
)
from src.domain.policies.member_reconciliation import is_repeat
from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.domain.validators.values import require_uuid
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import (
    MemberReconciliationReference,
    MemberRevisionProposal,
)


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReconciliationAggregate(HistoryAggregate):
    stream_name = "member-reconciliation"

    key: MemberKey | None = field(default=None, init=False)
    decision_id: UUID | None = field(default=None, init=False)
    proposal: MemberRevisionProposal | None = field(default=None, init=False)
    evidence_ids: frozenset[UUID] = field(default_factory=frozenset, init=False)
    reference: MemberReconciliationReference | None = field(default=None, init=False)
    trigger_ids: frozenset[UUID] = field(default_factory=frozenset, init=False)
    result: MemberReconciliationFinishedDomainEvent | None = field(
        default=None,
        init=False,
    )

    def observe(self, event: MemberReconciliationDomainEvent) -> None:
        self._validate_event(event)

        if self.proposal is None or not is_repeat(self, event):
            self._apply(event)

    def _validate_event(self, event: MemberReconciliationDomainEvent) -> None:
        self._check_stream(event)

        if isinstance(event, MemberReassessmentTriggeredDomainEvent) and (
            self.reference is None
            or self.reference.decision_id != event.reference.decision_id
            or self.reference.result_event_id != event.reference.result_event_id
        ):
            raise ReconciliationConflictException()

        if self.key is not None and (
            self.key != event.key or self.decision_id != event.decision_id
        ):
            raise ReconciliationConflictException()

    @override
    def _when(self, event: DomainEvent) -> None:
        if not isinstance(event, MemberReconciliationDomainEvent):
            raise InvalidReconciliationEventException()

        self._validate_event(event)

        if self.result is not None:
            raise ReconciliationConflictException()

        if isinstance(event, MemberReconciliationOpenedDomainEvent):
            if self.proposal is not None:
                raise ReconciliationConflictException()

            require_uuid(event.decision_id)

            if isinstance(event, MemberReassessmentOpenedDomainEvent):
                if event.decision_id == event.reference.decision_id:
                    raise ReconciliationConflictException()

                self.reference = event.reference
                self.trigger_ids = frozenset({event.reference.trigger_event_id})

            self.evidence_ids = event.proposal.evidence_ids
            self.key = event.key
            self.decision_id = event.decision_id
            self.proposal = event.proposal
            return

        if self.proposal is None:
            raise InvalidReconciliationEventException()

        match event:
            case MemberReassessmentTriggeredDomainEvent():
                if event.reference.trigger_event_id in self.trigger_ids:
                    raise InvalidReconciliationEventException()

                self.trigger_ids |= {event.reference.trigger_event_id}

            case MemberReconciliationEvidenceAddedDomainEvent():
                require_uuid(event.evidence_id)

                if event.evidence_id in self.evidence_ids:
                    raise InvalidReconciliationEventException()

                self.evidence_ids |= {event.evidence_id}

            case (
                MemberReconciliationAcceptedDomainEvent()
                | MemberReconciliationUnchangedDomainEvent()
                | MemberReconciliationRejectedDomainEvent()
            ):
                if event.review_version != self.current_version:
                    raise ReconciliationConflictException()

                MemberReconciliationValidator.validate_result(
                    self.proposal, self.evidence_ids, event
                )
                self.result = event

            case _:
                raise InvalidReconciliationEventException()
