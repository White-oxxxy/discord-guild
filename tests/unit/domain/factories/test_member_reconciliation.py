from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest

from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    ReconciliationConflictException,
)
from src.domain.event.member import GuildMemberOpeningDomainEvent
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
    MemberReconciliationUnchangedDomainEvent,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.member_reconciliation import MemberReconciliationEventFactory
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.uuid7 import uuid7_native
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import (
    MemberJoinEvidence,
    MemberRevisionProposal,
    RevisionAction,
)
from tests.factories.history import observation


@pytest.fixture
def factory(evidence_policy: MemberEvidencePolicy) -> MemberReconciliationEventFactory:
    return MemberReconciliationEventFactory(_policy=evidence_policy)


@pytest.fixture
def opening(
    member: GuildMemberAggregate, member_key: MemberKey
) -> GuildMemberOpeningDomainEvent:
    seen = observation(member_key, 5)
    event = MemberEventFactory.opening(
        member.id,
        replace(seen, last_confirmed_at=seen.observed_at - timedelta(seconds=3)),
        joined=True,
        joined_at=None,
    )
    member.observe(event)

    return event


@pytest.fixture
def proposal(opening: GuildMemberOpeningDomainEvent) -> MemberRevisionProposal:
    return MemberRevisionProposal(
        fact_id=opening.id,
        expected_version=opening.aggregate_version,
        action=RevisionAction.CORRECT,
        evidence_ids=frozenset({opening.observation.observation_id}),
        occurred_at=opening.observation.observed_at - timedelta(seconds=1),
    )


def _open(
    member_key: MemberKey, proposal: MemberRevisionProposal
) -> MemberReconciliationAggregate:
    review = MemberReconciliationAggregate(
        id=MemberReconciliationAggregate.new_stream_id()
    )
    review.observe(
        MemberReconciliationOpenedDomainEvent(
            aggregate_id=review.id,
            key=member_key,
            decision_id=uuid7_native(),
            proposal=proposal,
        )
    )

    return review


def test_pending_review_can_later_accept_join_without_mutating_member(
    factory: MemberReconciliationEventFactory,
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
) -> None:
    seen = opening.observation
    review = _open(seen.key, proposal)
    initial = review.pull_events()
    decide = factory.from_evidence

    assert decide(review, [opening], decided_at=seen.observed_at) is None
    assert proposal.occurred_at is not None
    evidence = MemberJoinEvidence(observation=seen, joined_at=proposal.occurred_at)
    event = decide(review, [opening], decided_at=seen.observed_at, joins=[evidence])

    assert isinstance(event, MemberReconciliationAcceptedDomainEvent)
    assert event.aggregate_id == review.id
    assert event.key == seen.key
    assert event.decision_id == review.decision_id
    assert event.decided_at == seen.observed_at
    assert opening.occurred_at is None
    assert review.result is None
    assert review.pull_events() == []

    review.observe(event)
    restored = MemberReconciliationAggregate.rehydrate(
        [*initial, *review.pull_events()]
    )
    assert restored.result == event
    assert restored.pull_events() == []

    with pytest.raises(ReconciliationConflictException):
        decide(restored, [opening], decided_at=seen.observed_at, joins=[evidence])


def test_matching_known_time_finishes_review_without_correction(
    factory: MemberReconciliationEventFactory,
    opening: GuildMemberOpeningDomainEvent,
) -> None:
    seen = opening.observation
    known = replace(opening, occurred_at=seen.observed_at)
    proposal = MemberRevisionProposal(
        fact_id=known.id,
        expected_version=known.aggregate_version,
        action=RevisionAction.CORRECT,
        evidence_ids=frozenset({seen.observation_id}),
        occurred_at=known.occurred_at,
    )
    review = _open(seen.key, proposal)
    event = factory.from_evidence(review, [known], decided_at=seen.observed_at)

    assert isinstance(event, MemberReconciliationUnchangedDomainEvent)
    review.observe(event)
    assert review.result == event


@pytest.mark.parametrize(
    "reason",
    [
        "fact_not_active",
        "invalid_retraction",
        "invalid_target",
        "outside_observation_bounds",
        "invalid_time_order",
    ],
)
def test_rejection_preserves_policy_reason(
    factory: MemberReconciliationEventFactory,
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
    reason: str,
) -> None:
    seen = opening.observation

    match reason:
        case "fact_not_active":
            proposal = replace(proposal, fact_id=uuid4())

        case "invalid_retraction":
            proposal = replace(
                proposal, action=RevisionAction.RETRACT, occurred_at=None
            )

        case "invalid_target":
            proposal = replace(proposal, action=RevisionAction.COMPLETE_ROLE_ENDINGS)

        case "outside_observation_bounds":
            proposal = replace(proposal, occurred_at=seen.last_confirmed_at)

        case "invalid_time_order":
            proposal = replace(
                proposal, occurred_at=seen.observed_at + timedelta(seconds=1)
            )

    review = _open(seen.key, proposal)
    event = factory.from_evidence(
        review, [opening], decided_at=seen.observed_at + timedelta(seconds=2)
    )

    assert isinstance(event, MemberReconciliationRejectedDomainEvent)
    assert event.reason == reason

    review.observe(event)
    restored = MemberReconciliationAggregate.rehydrate(review.pull_events())
    assert restored.result == event


def test_version_conflict_does_not_close_review(
    factory: MemberReconciliationEventFactory,
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
) -> None:
    seen = opening.observation
    review = _open(
        seen.key, replace(proposal, expected_version=proposal.expected_version.bump())
    )

    with pytest.raises(ReconciliationConflictException):
        factory.from_evidence(review, [opening], decided_at=seen.observed_at)

    assert review.result is None
