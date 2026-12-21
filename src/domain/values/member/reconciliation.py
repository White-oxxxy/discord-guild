from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.base import CompositeValueObject
from src.domain.values.member.base import MemberObservation


class RevisionAction(StrEnum):
    CORRECT = "correct"
    RETRACT = "retract"
    COMPLETE_ROLE_ENDINGS = "complete_role_endings"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberRevisionProposal(CompositeValueObject):
    fact_id: UUID
    expected_version: AggregateVersion
    action: RevisionAction
    evidence_ids: frozenset[UUID]
    occurred_at: datetime | None = None

    def __post_init__(self) -> None:
        MemberReconciliationValidator.validate_proposal(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberJoinEvidence(CompositeValueObject):
    observation: MemberObservation
    joined_at: datetime

    def __post_init__(self) -> None:
        MemberReconciliationValidator.validate_join_evidence(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberTimeSupport(CompositeValueObject):
    observation_id: UUID
    fact_ids: frozenset[UUID]
    original_observation_id: UUID | None = None
    departure_time_event_id: UUID | None = None

    def __post_init__(self) -> None:
        MemberReconciliationValidator.validate_support(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberReconciliationReference(CompositeValueObject):
    decision_id: UUID
    result_event_id: UUID
    trigger_event_id: UUID

    def __post_init__(self) -> None:
        MemberReconciliationValidator.validate_reference(self)
