from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    ReconciliationConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDomainEvent,
    GuildMemberFactDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberOpeningDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.event.member_reconciliation import MemberReassessmentOpenedDomainEvent
from src.domain.policies.member_revision import MemberRevisionPolicy
from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.domain.validators.member_revision import MemberRevisionValidator
from src.domain.values.member.base import MemberObservation
from src.domain.values.member.reconciliation import (
    MemberJoinEvidence,
    MemberTimeSupport,
    RevisionAction,
)


class EvidenceVerdict(StrEnum):
    PENDING = "pending"
    ACCEPTED = "accepted"
    UNCHANGED = "unchanged"
    REJECTED = "rejected"


class RejectionReason(StrEnum):
    FACT_NOT_ACTIVE = "fact_not_active"
    INVALID_RETRACTION = "invalid_retraction"
    INVALID_TARGET = "invalid_target"
    OUTSIDE_OBSERVATION_BOUNDS = "outside_observation_bounds"
    INVALID_TIME_ORDER = "invalid_time_order"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberEvidencePolicy:
    _validator: MemberReconciliationValidator

    @staticmethod
    def presence_facts(
        facts: Iterable[GuildMemberFactDomainEvent],
    ) -> Iterable[GuildMemberFactDomainEvent]:
        presence = (
            GuildMemberOpeningDomainEvent,
            MemberRoleAssignedDomainEvent,
            MemberRoleDiscoveredDomainEvent,
            MemberRoleRemovedDomainEvent,
        )

        return (event for event in facts if isinstance(event, presence))

    @staticmethod
    def presence_keys(
        facts: Iterable[GuildMemberFactDomainEvent],
    ) -> set[tuple[UUID, MemberObservation]]:
        return {
            (event.membership_id, event.observation)
            for event in MemberEvidencePolicy.presence_facts(facts)
        }

    @staticmethod
    def presence_observations(
        active: Iterable[GuildMemberFactDomainEvent],
        membership_id: UUID,
    ) -> set[MemberObservation]:
        return {
            observation
            for period, observation in MemberEvidencePolicy.presence_keys(active)
            if period == membership_id
        }

    @staticmethod
    def presence_evidence(
        active: Iterable[GuildMemberFactDomainEvent],
        stream: MemberEvidenceAggregate,
        membership_id: UUID,
    ) -> tuple[MemberJoinEvidence, ...]:
        observations = MemberEvidencePolicy.presence_observations(active, membership_id)
        confirmations = (
            item
            for (_, period), item in stream.confirmed.items()
            if period == membership_id
        )

        return tuple(
            item
            for item in (*stream.active, *confirmations)
            if item.observation in observations
        )

    def late_confirmations(
        self,
        opened: MemberReassessmentOpenedDomainEvent,
        history: Sequence[DomainEvent],
        stream: MemberEvidenceAggregate,
    ) -> frozenset[UUID]:
        if stream.key is not None and stream.key != opened.key:
            raise ReconciliationConflictException()

        self._validator.validate_history(history, opened.key)
        self._validator.validate_revocation(opened, history)

        proposal = opened.proposal
        revisions = MemberRevisionValidator(history, stored_version=len(history))

        if not isinstance(
            revisions.active.get(proposal.fact_id), GuildMemberOpeningDomainEvent
        ):
            return frozenset()

        candidates = self.presence_evidence(
            revisions.active.values(), stream, proposal.fact_id
        )

        if any(item.joined_at != proposal.occurred_at for item in candidates):
            return frozenset()

        return frozenset(item.observation.observation_id for item in candidates)

    @staticmethod
    def select_joins(
        review: MemberReconciliationAggregate,
        stream: MemberEvidenceAggregate,
    ) -> tuple[MemberJoinEvidence, ...]:
        return tuple(MemberEvidencePolicy._join_sources(review, stream))

    @staticmethod
    def _join_sources(
        review: MemberReconciliationAggregate,
        stream: MemberEvidenceAggregate,
    ) -> dict[MemberJoinEvidence, UUID]:
        proposal = review.proposal

        if proposal is None or stream.key != review.key:
            return {}

        selected = {
            evidence: evidence.observation.observation_id
            for evidence in stream.active
            if evidence.observation.observation_id in review.evidence_ids
        }
        selected.update(
            (evidence, original)
            for (original, membership_id), evidence in stream.confirmed.items()
            if membership_id == proposal.fact_id
            and evidence.observation.observation_id in review.evidence_ids
        )

        return selected

    def evaluate(
        self,
        review: MemberReconciliationAggregate,
        history: Sequence[DomainEvent],
        *,
        joins: Sequence[MemberJoinEvidence] = (),
    ) -> EvidenceVerdict:
        sources = {item: item.observation.observation_id for item in joins}
        assessment = self._assess(review, history, sources)

        if isinstance(assessment, frozenset):
            return EvidenceVerdict.ACCEPTED

        if isinstance(assessment, RejectionReason):
            return EvidenceVerdict.REJECTED

        return assessment

    def assess(
        self,
        review: MemberReconciliationAggregate,
        history: Sequence[DomainEvent],
        *,
        stream: MemberEvidenceAggregate,
    ) -> EvidenceVerdict | RejectionReason | frozenset[MemberTimeSupport]:
        return self._assess(review, history, self._join_sources(review, stream))

    def _assess(
        self,
        review: MemberReconciliationAggregate,
        history: Sequence[DomainEvent],
        joins: Mapping[MemberJoinEvidence, UUID],
    ) -> EvidenceVerdict | RejectionReason | frozenset[MemberTimeSupport]:
        proposal = self._validator.validate_review_context(
            review, history, tuple(joins)
        )
        revisions = MemberRevisionValidator(history, stored_version=len(history))
        origin = revisions.active.get(proposal.fact_id)

        if origin is None:
            return RejectionReason.FACT_NOT_ACTIVE

        if proposal.action is RevisionAction.RETRACT:
            try:
                MemberRevisionPolicy.retraction(revisions.active.values(), origin)
            except InvalidFactRevisionException:
                return RejectionReason.INVALID_RETRACTION

            return EvidenceVerdict.PENDING

        at = proposal.occurred_at

        if at is None or isinstance(origin, MemberRoleEndedWithMembershipDomainEvent):
            return RejectionReason.INVALID_TARGET

        complete = proposal.action is RevisionAction.COMPLETE_ROLE_ENDINGS

        if complete and not isinstance(origin, GuildMemberLeftDomainEvent):
            return RejectionReason.INVALID_TARGET

        known = revisions.times.get(origin.id)

        if known is not None and known != at:
            return EvidenceVerdict.PENDING

        if known is None and any(
            isinstance(event, MemberFactTimeRevokedDomainEvent)
            and event.fact_id == origin.id
            for event in history[proposal.expected_version.value :]
        ):
            return EvidenceVerdict.PENDING

        try:
            MemberRevisionPolicy.validate_bounds(origin, at)
        except InvalidFactRevisionException:
            return RejectionReason.OUTSIDE_OBSERVATION_BOUNDS

        try:
            MemberRevisionPolicy.validate_time(
                revisions.active.values(), revisions.times, origin, at
            )
        except InvalidFactRevisionException:
            return RejectionReason.INVALID_TIME_ORDER

        if known is not None and not joins:
            source = revisions.time_sources[origin.id]
            current = source.observation.observation_id
            original = origin.observation.observation_id

            if current not in review.evidence_ids or not review.evidence_ids <= {
                current,
                original,
            }:
                return EvidenceVerdict.PENDING

            if not complete:
                return EvidenceVerdict.UNCHANGED

            return self._role_endings(revisions, origin, at, source)

        if joins and isinstance(origin, GuildMemberOpeningDomainEvent):
            return self._join(
                revisions.active.values(), origin, review.evidence_ids, joins, at, known
            )

        return EvidenceVerdict.PENDING

    @staticmethod
    def _role_endings(
        revisions: MemberRevisionValidator,
        origin: GuildMemberFactDomainEvent,
        at: datetime,
        source: GuildMemberDomainEvent,
    ) -> EvidenceVerdict | frozenset[MemberTimeSupport]:
        try:
            missing = MemberRevisionPolicy.missing_role_endings(
                revisions.active.values(), origin, revisions.times, at
            )
        except InvalidFactRevisionException:
            return EvidenceVerdict.PENDING

        if not missing:
            return EvidenceVerdict.UNCHANGED

        return frozenset(
            {
                MemberTimeSupport(
                    observation_id=source.observation.observation_id,
                    departure_time_event_id=source.id,
                    fact_ids=frozenset({origin.id}),
                )
            }
        )

    @staticmethod
    def _join(
        active: Iterable[GuildMemberFactDomainEvent],
        origin: GuildMemberOpeningDomainEvent,
        evidence_ids: frozenset[UUID],
        joins: Mapping[MemberJoinEvidence, UUID],
        at: datetime,
        known: datetime | None,
    ) -> EvidenceVerdict | frozenset[MemberTimeSupport]:
        facts: dict[MemberObservation, set[UUID]] = {
            evidence.observation: set() for evidence in joins
        }

        for fact in MemberEvidencePolicy.presence_facts(active):
            if fact.membership_id == origin.id and fact.observation in facts:
                facts[fact.observation].add(fact.id)

        matched = {origin.observation.observation_id}

        for evidence in joins:
            if not facts[evidence.observation] or evidence.joined_at != at:
                return EvidenceVerdict.PENDING

            matched.add(evidence.observation.observation_id)

        if not evidence_ids <= matched:
            return EvidenceVerdict.PENDING

        if known is not None:
            return EvidenceVerdict.UNCHANGED

        return frozenset(
            MemberTimeSupport(
                observation_id=evidence.observation.observation_id,
                original_observation_id=original,
                fact_ids=frozenset(facts[evidence.observation]),
            )
            for evidence, original in joins.items()
        )
