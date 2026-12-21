from dataclasses import dataclass
from uuid import UUID

from src.domain.event.history import HistoryDomainEvent
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import MemberJoinEvidence


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberEvidenceDomainEvent(HistoryDomainEvent):
    key: MemberKey


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberJoinTimeObservedDomainEvent(MemberEvidenceDomainEvent):
    event_name = "guild.member_evidence.join_time_observed"

    evidence: MemberJoinEvidence


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberPresenceConfirmedDomainEvent(MemberEvidenceDomainEvent):
    event_name = "guild.member_evidence.presence_confirmed"

    original_observation_id: UUID
    membership_id: UUID
    evidence: MemberJoinEvidence


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberEvidenceInvalidatedDomainEvent(MemberEvidenceDomainEvent):
    event_name = "guild.member_evidence.invalidated"

    observation_id: UUID
    reason: str
