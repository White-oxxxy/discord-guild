from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.domain.event.history import HistoryDomainEvent
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import (
    MemberReconciliationReference,
    MemberRevisionProposal,
    MemberTimeSupport,
)


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReconciliationDomainEvent(HistoryDomainEvent):
    key: MemberKey
    decision_id: UUID


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReconciliationOpenedDomainEvent(MemberReconciliationDomainEvent):
    event_name = "guild.member_reconciliation.opened"

    proposal: MemberRevisionProposal


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReconciliationEvidenceAddedDomainEvent(MemberReconciliationDomainEvent):
    event_name = "guild.member_reconciliation.evidence_added"

    evidence_id: UUID


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReconciliationFinishedDomainEvent(MemberReconciliationDomainEvent):
    decided_at: datetime
    review_version: AggregateVersion
    evidence_version: AggregateVersion
    member_version: AggregateVersion | None = None


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReconciliationAcceptedDomainEvent(MemberReconciliationFinishedDomainEvent):
    event_name = "guild.member_reconciliation.accepted"

    supports: frozenset[MemberTimeSupport] | None = None


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReconciliationUnchangedDomainEvent(MemberReconciliationFinishedDomainEvent):
    event_name = "guild.member_reconciliation.unchanged"


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReconciliationRejectedDomainEvent(MemberReconciliationFinishedDomainEvent):
    event_name = "guild.member_reconciliation.rejected"

    reason: str


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReassessmentOpenedDomainEvent(MemberReconciliationOpenedDomainEvent):
    event_name = "guild.member_reconciliation.reassessment_opened"

    reference: MemberReconciliationReference


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReassessmentTriggeredDomainEvent(MemberReconciliationDomainEvent):
    event_name = "guild.member_reconciliation.reassessment_triggered"

    reference: MemberReconciliationReference
