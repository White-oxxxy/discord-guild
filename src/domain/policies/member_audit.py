from collections import Counter, defaultdict
from collections.abc import Iterable
from datetime import datetime
from uuid import UUID

from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberFactDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberOpeningDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleRemovedDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipCorrectedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.values.member.base import MemberAuditEntry, MemberKey

type RoleChange = MemberRoleAssignedDomainEvent | MemberRoleRemovedDomainEvent
type ChangeKey = tuple[UUID, frozenset[str], frozenset[str]]
type Match = tuple[GuildMemberFactDomainEvent, ...]


def same_entry(first: MemberAuditEntry, second: MemberAuditEntry) -> bool:
    return (
        first.audit_entry_id == second.audit_entry_id
        and first.audit_created_at == second.audit_created_at
        and first.action == second.action
        and set(first.added_role_ids) == set(second.added_role_ids)
        and set(first.removed_role_ids) == set(second.removed_role_ids)
    )


class MemberAuditPolicy:
    def __init__(self, key: MemberKey, history: Iterable[DomainEvent]) -> None:
        self._key = key
        self._starts: dict[UUID, datetime] = {}
        self._exits: dict[UUID, GuildMemberLeftDomainEvent] = {}
        self._changes: dict[ChangeKey, Match] = {}
        self._confirmed: dict[UUID, datetime] = {}
        self._retracted: set[UUID] = set()
        groups: dict[tuple[UUID, UUID], list[RoleChange]] = defaultdict(list)

        for event in history:
            if isinstance(
                event, (MembershipRetractedDomainEvent, MemberRoleRetractedDomainEvent)
            ):
                if event.observation.key == key:
                    self._retracted.add(event.fact_id)

                continue

            if isinstance(event, MemberFactTimeRevokedDomainEvent):
                if event.observation.key == key:
                    self._confirmed.pop(event.fact_id, None)

                continue

            if isinstance(
                event,
                (MemberFactTimeConfirmedDomainEvent, MembershipCorrectedDomainEvent),
            ):
                if event.observation.key == key:
                    self._confirmed[event.fact_id] = event.occurred_at

                continue

            if (
                not isinstance(event, GuildMemberFactDomainEvent)
                or event.observation.key != key
            ):
                continue

            if event.occurred_at is not None:
                self._confirmed[event.id] = event.occurred_at

            match event:
                case GuildMemberOpeningDomainEvent():
                    self._starts[event.membership_id] = event.observation.observed_at

                case GuildMemberLeftDomainEvent():
                    self._exits[event.membership_id] = event

                case MemberRoleAssignedDomainEvent() | MemberRoleRemovedDomainEvent():
                    groups[
                        event.membership_id, event.observation.observation_id
                    ].append(event)

        for (period, _), changes in groups.items():
            if any(change.id in self._retracted for change in changes):
                continue

            added = frozenset(
                change.role_id.value
                for change in changes
                if isinstance(change, MemberRoleAssignedDomainEvent)
            )
            removed = frozenset(
                change.role_id.value
                for change in changes
                if isinstance(change, MemberRoleRemovedDomainEvent)
            )
            signature = period, added, removed
            self._changes[signature] = (
                () if signature in self._changes else tuple(changes)
            )

    def match(
        self,
        audits: Iterable[GuildMemberAuditObservedDomainEvent],
    ) -> dict[UUID, Match]:
        candidates = {
            audit.id: self._candidate(audit)
            for audit in audits
            if audit.observation.key == self._key
        }
        references = Counter(fact.id for facts in candidates.values() for fact in facts)

        return {
            audit_id: facts
            for audit_id, facts in candidates.items()
            if facts and all(references[fact.id] == 1 for fact in facts)
        }

    def _candidate(self, audit: GuildMemberAuditObservedDomainEvent) -> Match:
        entry = audit.entry
        period = next(
            (
                key
                for key, start in reversed(self._starts.items())
                if self._confirmed.get(key, start) <= entry.audit_created_at
            ),
            None,
        )

        if period is None or period in self._retracted:
            return ()

        departure = self._exits.get(period)

        if entry.action == "kick":
            return (departure,) if departure is not None else ()

        if departure is not None:
            ended_at = self._confirmed.get(
                departure.id, departure.observation.observed_at
            )

            if entry.audit_created_at > ended_at:
                return ()

        signature = (
            period,
            frozenset(entry.added_role_ids),
            frozenset(entry.removed_role_ids),
        )

        return self._changes.get(signature, ())
