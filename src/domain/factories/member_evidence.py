from collections.abc import Sequence
from uuid import UUID

from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_evidence.exception import (
    MemberEvidenceConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberFactDomainEvent,
    GuildMemberOpeningDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.domain.validators.member_revision import MemberRevisionValidator
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.reconciliation import MemberJoinEvidence


class MemberEvidenceEventFactory:
    @staticmethod
    def invalidations_after_retraction(
        stream: MemberEvidenceAggregate,
        history: Sequence[DomainEvent],
        *,
        expected_member_version: AggregateVersion,
        expected_evidence_version: AggregateVersion,
    ) -> tuple[MemberEvidenceInvalidatedDomainEvent, ...]:
        if (
            len(history) != expected_member_version.value
            or stream.current_version != expected_evidence_version
        ):
            raise MemberEvidenceConflictException()

        key = stream.key
        confirmed = stream.confirmed

        if key is None or not confirmed:
            return ()

        MemberReconciliationValidator.validate_history(history, key)
        revisions = MemberRevisionValidator(history, stored_version=len(history))

        withdrawn = MemberEvidencePolicy.presence_keys(
            event
            for event in history
            if isinstance(event, GuildMemberFactDomainEvent)
            and event.id not in revisions.active
        )
        withdrawn.difference_update(
            MemberEvidencePolicy.presence_keys(revisions.active.values())
        )

        return tuple(
            MemberEvidenceInvalidatedDomainEvent(
                aggregate_id=stream.id,
                key=key,
                observation_id=evidence.observation.observation_id,
                reason="presence_facts_retracted",
            )
            for (_, period), evidence in confirmed.items()
            if (period, evidence.observation) in withdrawn
        )

    @staticmethod
    def presence(
        stream: MemberEvidenceAggregate,
        history: Sequence[DomainEvent],
        *,
        membership_id: UUID,
        evidence: MemberJoinEvidence,
    ) -> MemberPresenceConfirmedDomainEvent | None:
        observation = evidence.observation

        if stream.key is not None and stream.key != observation.key:
            raise MemberEvidenceConflictException()

        MemberReconciliationValidator.validate_history(history, observation.key)
        revisions = MemberRevisionValidator(history, stored_version=len(history))
        opening = revisions.active.get(membership_id)

        if not isinstance(opening, GuildMemberOpeningDomainEvent):
            return None

        present = MemberEvidencePolicy.presence_observations(
            revisions.active.values(), membership_id
        )

        if observation not in present:
            return None

        for original in stream.active:
            if (
                original.observation.source == observation.source
                and original.joined_at == evidence.joined_at
                and original.observation not in present
            ):
                return MemberPresenceConfirmedDomainEvent(
                    aggregate_id=stream.id,
                    key=observation.key,
                    original_observation_id=original.observation.observation_id,
                    membership_id=membership_id,
                    evidence=evidence,
                )

        return None
