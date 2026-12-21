from dataclasses import dataclass, field
from typing import override
from uuid import UUID

from src.domain.aggregates.history.base import HistoryAggregate
from src.domain.aggregates.member_evidence.exception import (
    InvalidMemberEvidenceEventException,
    MemberEvidenceConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member_evidence import (
    MemberEvidenceDomainEvent,
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.policies.member_evidence_observation import (
    JoinEvidenceKey,
    MemberEvidenceObservationPolicy,
    PresenceKey,
)
from src.domain.validators.values import non_blank, require_uuid
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import MemberJoinEvidence


@dataclass(
    kw_only=True,
    slots=True,
)
class MemberEvidenceAggregate(HistoryAggregate):
    stream_name = "member-evidence"

    key: MemberKey | None = field(default=None, init=False)
    _recorded: dict[UUID, MemberJoinEvidence] = field(default_factory=dict, init=False)
    _active: dict[JoinEvidenceKey, UUID] = field(default_factory=dict, init=False)
    _links: dict[UUID, PresenceKey] = field(default_factory=dict, init=False)
    _confirmed: dict[PresenceKey, UUID] = field(default_factory=dict, init=False)
    _invalidated: dict[UUID, str] = field(default_factory=dict, init=False)

    @property
    def active(self) -> tuple[MemberJoinEvidence, ...]:
        return tuple(self._recorded[identity] for identity in self._active.values())

    @property
    def confirmed(self) -> dict[PresenceKey, MemberJoinEvidence]:
        return {
            key: self._recorded[identity]
            for key, identity in self._confirmed.items()
            if key[0] not in self._invalidated
        }

    def observe(self, event: MemberEvidenceDomainEvent) -> None:
        self._validate_event(event)

        match event:
            case MemberJoinTimeObservedDomainEvent():
                accepted = MemberEvidenceObservationPolicy.accepts_join(
                    event.evidence, self._recorded, self._active
                )

            case MemberPresenceConfirmedDomainEvent():
                accepted = MemberEvidenceObservationPolicy.accepts_presence(
                    event, self._recorded, self._links, self._confirmed
                )

            case MemberEvidenceInvalidatedDomainEvent():
                accepted = MemberEvidenceObservationPolicy.accepts_invalidation(
                    event.observation_id, event.reason, self._invalidated
                )

            case _:
                raise InvalidMemberEvidenceEventException()

        if accepted:
            self._apply(event)

    def _validate_event(self, event: MemberEvidenceDomainEvent) -> None:
        self._check_stream(event)

        if self.key is not None and self.key != event.key:
            raise MemberEvidenceConflictException()

        if isinstance(
            event,
            (MemberJoinTimeObservedDomainEvent, MemberPresenceConfirmedDomainEvent),
        ) and (event.key != event.evidence.observation.key):
            raise MemberEvidenceConflictException()

    @override
    def _when(self, event: DomainEvent) -> None:
        if not isinstance(event, MemberEvidenceDomainEvent):
            raise InvalidMemberEvidenceEventException()

        self._validate_event(event)

        match event:
            case MemberJoinTimeObservedDomainEvent():
                evidence = event.evidence
                observation = evidence.observation
                identity = observation.observation_id
                key = (observation.source, evidence.joined_at)

                if identity in self._recorded or key in self._active:
                    raise InvalidMemberEvidenceEventException()

                self._recorded[identity] = evidence
                self._active[key] = identity

            case MemberPresenceConfirmedDomainEvent():
                require_uuid(event.membership_id)
                evidence = event.evidence
                observation = evidence.observation
                identity = observation.observation_id
                original = self._active.get((observation.source, evidence.joined_at))
                link = (event.original_observation_id, event.membership_id)

                if (
                    original is None
                    or original != event.original_observation_id
                    or identity in self._recorded
                    or link in self._confirmed
                ):
                    raise InvalidMemberEvidenceEventException()

                self._recorded[identity] = evidence
                self._links[identity] = link
                self._confirmed[link] = identity

            case MemberEvidenceInvalidatedDomainEvent():
                identity = event.observation_id
                evidence = self._recorded.get(identity)

                if (
                    evidence is None
                    or identity in self._invalidated
                    or not non_blank(event.reason)
                ):
                    raise InvalidMemberEvidenceEventException()

                if identity in self._links:
                    del self._confirmed[self._links[identity]]
                else:
                    del self._active[evidence.observation.source, evidence.joined_at]

                self._invalidated[identity] = event.reason

            case _:
                raise InvalidMemberEvidenceEventException()

        self.key = event.key
