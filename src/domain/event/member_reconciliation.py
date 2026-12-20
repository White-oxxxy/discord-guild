from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.domain.event.history import HistoryDomainEvent
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import MemberRevisionProposal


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


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberReconciliationAcceptedDomainEvent(MemberReconciliationFinishedDomainEvent):
    event_name = "guild.member_reconciliation.accepted"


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
