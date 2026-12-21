from collections.abc import Mapping
from datetime import datetime
from uuid import UUID

from src.domain.aggregates.member_evidence.exception import (
    MemberEvidenceConflictException,
)
from src.domain.event.member_evidence import MemberPresenceConfirmedDomainEvent
from src.domain.values.member.base import Source
from src.domain.values.member.reconciliation import MemberJoinEvidence

type JoinEvidenceKey = tuple[Source, datetime]
type PresenceKey = tuple[UUID, UUID]


class MemberEvidenceObservationPolicy:
    @staticmethod
    def accepts_join(
        evidence: MemberJoinEvidence,
        recorded: Mapping[UUID, MemberJoinEvidence],
        active: Mapping[JoinEvidenceKey, UUID],
    ) -> bool:
        observation = evidence.observation
        previous = recorded.get(observation.observation_id)

        if previous is not None and previous != evidence:
            raise MemberEvidenceConflictException()

        return (
            previous is None and (observation.source, evidence.joined_at) not in active
        )

    @staticmethod
    def accepts_presence(
        event: MemberPresenceConfirmedDomainEvent,
        recorded: Mapping[UUID, MemberJoinEvidence],
        links: Mapping[UUID, PresenceKey],
        confirmed: Mapping[PresenceKey, UUID],
    ) -> bool:
        identity = event.evidence.observation.observation_id
        key = (event.original_observation_id, event.membership_id)

        if identity in recorded:
            if recorded[identity] != event.evidence or links.get(identity) != key:
                raise MemberEvidenceConflictException()

            return False

        previous = confirmed.get(key)

        if previous is None:
            return True

        original = recorded[previous]

        if (
            original.joined_at != event.evidence.joined_at
            or original.observation.source != event.evidence.observation.source
        ):
            raise MemberEvidenceConflictException()

        return False

    @staticmethod
    def accepts_invalidation(
        observation_id: UUID,
        reason: str,
        invalidated: Mapping[UUID, str],
    ) -> bool:
        previous = invalidated.get(observation_id)

        if previous is not None and previous != reason:
            raise MemberEvidenceConflictException()

        return previous is None
