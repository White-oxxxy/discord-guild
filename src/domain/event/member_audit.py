from dataclasses import dataclass

from src.domain.event.history import HistoryDomainEvent
from src.domain.values.member.base import MemberAuditEntry, MemberObservation


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberAuditObservedDomainEvent(HistoryDomainEvent):
    event_name = "guild.member.audit_observed"

    observation: MemberObservation
    entry: MemberAuditEntry
