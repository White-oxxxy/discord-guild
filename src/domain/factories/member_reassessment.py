from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    ReconciliationConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    MemberFactTimeRevokedDomainEvent,
)
from src.domain.event.member_reconciliation import MemberReassessmentOpenedDomainEvent
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.policies.member_reassessment import (
    MemberReassessmentPolicy,
    ReassessmentVerdict,
)
from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import Delivery, MemberObservation, Source
from src.domain.values.member.reconciliation import (
    MemberReconciliationReference,
    MemberRevisionProposal,
    RevisionAction,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberReassessmentFactory:
    _policy: MemberReassessmentPolicy

    def after_loss(
        self,
        review_history: list[DomainEvent],
        history: list[DomainEvent],
        evidence_history: list[DomainEvent],
        *,
        trigger_event_id: UUID,
        decided_at: datetime,
        expected_review_version: AggregateVersion,
        expected_member_version: AggregateVersion,
        expected_evidence_version: AggregateVersion,
    ) -> (
        tuple[MemberFactTimeRevokedDomainEvent, MemberReassessmentOpenedDomainEvent]
        | ReassessmentVerdict
    ):
        verdict = self._policy.assess(
            review_history,
            history,
            evidence_history,
            trigger_event_id=trigger_event_id,
            expected_review_version=expected_review_version,
            expected_member_version=expected_member_version,
            expected_evidence_version=expected_evidence_version,
        )

        if isinstance(verdict, ReassessmentVerdict):
            return verdict

        result = verdict.result

        if decided_at < result.decided_at:
            raise ReconciliationConflictException()

        target = verdict.opening
        applied = verdict.correction
        decision_id = uuid7_native()
        reference = MemberReconciliationReference(
            decision_id=result.decision_id,
            result_event_id=result.id,
            trigger_event_id=trigger_event_id,
        )
        opened = MemberReassessmentOpenedDomainEvent(
            aggregate_id=MemberReconciliationAggregate.new_stream_id(),
            key=result.key,
            decision_id=decision_id,
            reference=reference,
            proposal=MemberRevisionProposal(
                fact_id=target.id,
                expected_version=expected_member_version.bump(),
                action=RevisionAction.CORRECT,
                occurred_at=applied.occurred_at,
                evidence_ids=frozenset({target.observation.observation_id}),
            ),
        )
        observation = MemberObservation(
            key=result.key,
            observation_id=opened.id,
            observed_at=decided_at,
            position=target.observation.position,
            source=Source.RECONCILIATION,
            delivery=Delivery.IMPORT,
        )
        (revoked,) = MemberRevisionFactory.revoke_time(
            history, target.id, observation, time_event_id=applied.id
        )

        return revoked, opened
