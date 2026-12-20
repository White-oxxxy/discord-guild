from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberFactDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberOpeningDomainEvent,
    MemberFactCorrectedDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.policies.member_revision import MemberRevisionPolicy
from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.domain.validators.member_revision import MemberRevisionValidator
from src.domain.values.member.reconciliation import MemberJoinEvidence, RevisionAction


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

    def evaluate(
        self,
        review: MemberReconciliationAggregate,
        history: Sequence[DomainEvent],
        *,
        joins: Sequence[MemberJoinEvidence] = (),
    ) -> EvidenceVerdict:
        assessment = self.assess(review, history, joins=joins)

        if isinstance(assessment, RejectionReason):
            return EvidenceVerdict.REJECTED

        return assessment

    def assess(
        self,
        review: MemberReconciliationAggregate,
        history: Sequence[DomainEvent],
        *,
        joins: Sequence[MemberJoinEvidence] = (),
    ) -> EvidenceVerdict | RejectionReason:
        proposal = self._validator.validate_review_context(review, history, joins)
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

        if (
            known is not None
            and not joins
            and self._current_time_is_cited(history, origin, review.evidence_ids)
        ):
            if not complete:
                return EvidenceVerdict.UNCHANGED

            return self._role_endings(revisions, origin, at)

        if joins and isinstance(origin, GuildMemberOpeningDomainEvent):
            return self._join(
                revisions.active.values(), origin, review.evidence_ids, joins, at, known
            )

        return EvidenceVerdict.PENDING

    @staticmethod
    def _current_time_is_cited(
        history: Sequence[DomainEvent],
        origin: GuildMemberFactDomainEvent,
        evidence_ids: frozenset[UUID],
    ) -> bool:
        original = origin.observation.observation_id

        for event in reversed(history):
            if (
                isinstance(
                    event,
                    (
                        MemberFactTimeConfirmedDomainEvent,
                        MemberFactCorrectedDomainEvent,
                    ),
                )
                and event.fact_id == origin.id
            ):
                current = event.observation.observation_id
                return current in evidence_ids and evidence_ids <= {current, original}

        return evidence_ids == {original}

    @staticmethod
    def _role_endings(
        revisions: MemberRevisionValidator,
        origin: GuildMemberFactDomainEvent,
        at: datetime,
    ) -> EvidenceVerdict:
        try:
            missing = MemberRevisionPolicy.missing_role_endings(
                revisions.active.values(), origin, revisions.times, at
            )
        except InvalidFactRevisionException:
            return EvidenceVerdict.PENDING

        return EvidenceVerdict.ACCEPTED if missing else EvidenceVerdict.UNCHANGED

    @staticmethod
    def _join(
        active: Iterable[GuildMemberFactDomainEvent],
        origin: GuildMemberOpeningDomainEvent,
        evidence_ids: frozenset[UUID],
        joins: Sequence[MemberJoinEvidence],
        at: datetime,
        known: datetime | None,
    ) -> EvidenceVerdict:
        presence = (
            GuildMemberOpeningDomainEvent,
            MemberRoleAssignedDomainEvent,
            MemberRoleDiscoveredDomainEvent,
            MemberRoleRemovedDomainEvent,
        )
        observations = {
            event.observation
            for event in active
            if event.membership_id == origin.id and isinstance(event, presence)
        }

        matched: set[UUID] = set()

        for evidence in joins:
            observation = evidence.observation

            if observation not in observations or evidence.joined_at != at:
                return EvidenceVerdict.PENDING

            matched.add(observation.observation_id)

        matched.add(origin.observation.observation_id)

        if not evidence_ids <= matched:
            return EvidenceVerdict.PENDING

        return (
            EvidenceVerdict.UNCHANGED if known is not None else EvidenceVerdict.ACCEPTED
        )
