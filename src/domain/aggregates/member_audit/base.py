from dataclasses import dataclass, field
from typing import override

from src.domain.aggregates.history.base import HistoryAggregate
from src.domain.aggregates.member_audit.exception import (
    InvalidMemberAuditEventException,
    MemberAuditObservationConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.policies.member_audit import same_entry
from src.domain.values.member.base import Source


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildMemberAuditAggregate(HistoryAggregate):
    stream_name = "guild-member-audit"

    evidence: GuildMemberAuditObservedDomainEvent | None = field(
        default=None, init=False
    )

    def observe(self, event: GuildMemberAuditObservedDomainEvent) -> None:
        if self.evidence is None:
            self._apply(event)
            return

        self._check_stream(event)

        if self.evidence.observation.key != event.observation.key or not same_entry(
            self.evidence.entry, event.entry
        ):
            raise MemberAuditObservationConflictException()

    @override
    def _when(self, event: DomainEvent) -> None:
        if not isinstance(event, GuildMemberAuditObservedDomainEvent):
            raise InvalidMemberAuditEventException()

        self._check_stream(event)

        if (
            self.evidence is not None
            or event.observation.source is not Source.AUDIT
            or event.entry.audit_created_at > event.observation.observed_at
        ):
            raise InvalidMemberAuditEventException()

        self.evidence = event
