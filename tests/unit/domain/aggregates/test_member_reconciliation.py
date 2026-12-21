from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from src.domain.aggregates.exception import DifferentAggregatesEventsInStreamException
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    InvalidReconciliationEventException,
    ReconciliationConflictException,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationFinishedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
    MemberReconciliationUnchangedDomainEvent,
)
from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey
from src.domain.values.member.exception import InvalidRevisionProposalException
from src.domain.values.member.reconciliation import (
    MemberRevisionProposal,
    RevisionAction,
)
from src.domain.values.user import UserDiscordIdValue

NOW = datetime(2026, 12, 1, tzinfo=UTC)


@pytest.fixture
def opened(member_key: MemberKey) -> MemberReconciliationOpenedDomainEvent:
    return MemberReconciliationOpenedDomainEvent(
        aggregate_id=MemberReconciliationAggregate.new_stream_id(),
        key=member_key,
        decision_id=uuid7_native(),
        proposal=MemberRevisionProposal(
            fact_id=uuid4(),
            expected_version=AggregateVersion(7),
            action=RevisionAction.CORRECT,
            evidence_ids=frozenset({uuid4()}),
            occurred_at=NOW,
        ),
    )


@pytest.fixture
def evidence(
    opened: MemberReconciliationOpenedDomainEvent,
) -> MemberReconciliationEvidenceAddedDomainEvent:
    return MemberReconciliationEvidenceAddedDomainEvent(
        aggregate_id=opened.aggregate_id,
        key=opened.key,
        decision_id=opened.decision_id,
        evidence_id=uuid4(),
    )


@pytest.fixture(params=["accepted", "unchanged", "rejected"])
def result(
    request: pytest.FixtureRequest, opened: MemberReconciliationOpenedDomainEvent
) -> MemberReconciliationFinishedDomainEvent:
    if request.param == "rejected":
        return MemberReconciliationRejectedDomainEvent(
            aggregate_id=opened.aggregate_id,
            key=opened.key,
            decision_id=opened.decision_id,
            decided_at=NOW,
            review_version=AggregateVersion(2),
            evidence_version=AggregateVersion(1),
            reason="conflicting_evidence",
        )

    event_type = (
        MemberReconciliationAcceptedDomainEvent
        if request.param == "accepted"
        else MemberReconciliationUnchangedDomainEvent
    )

    return event_type(
        aggregate_id=opened.aggregate_id,
        key=opened.key,
        decision_id=opened.decision_id,
        decided_at=NOW,
        review_version=AggregateVersion(2),
        evidence_version=AggregateVersion(1),
    )


def test_review_resumes_and_replays_without_new_events(
    opened: MemberReconciliationOpenedDomainEvent,
    evidence: MemberReconciliationEvidenceAddedDomainEvent,
    result: MemberReconciliationFinishedDomainEvent,
) -> None:
    review = MemberReconciliationAggregate(id=opened.aggregate_id)
    review.observe(opened)
    review.observe(
        replace(evidence, evidence_id=next(iter(opened.proposal.evidence_ids)))
    )
    review.observe(evidence)
    originals = review.pull_events()
    assert originals == [opened, evidence]

    pending = MemberReconciliationAggregate.rehydrate(originals)
    assert pending.result is None
    assert pending.evidence_ids == opened.proposal.evidence_ids | {evidence.evidence_id}
    with pytest.raises(ReconciliationConflictException):
        pending.observe(replace(result, review_version=AggregateVersion(1)))

    pending.observe(result)
    assert pending.pull_events() == [result]

    history = [*originals, result]
    restored = MemberReconciliationAggregate.rehydrate(history)
    restored.observe(replace(opened))
    restored.observe(replace(evidence))
    restored.observe(replace(result))

    assert restored.pull_events() == []
    assert restored.loaded_version == restored.current_version == AggregateVersion(3)
    assert restored.result == result
    assert restored.proposal == opened.proposal
    assert restored.decision_id == opened.decision_id

    with pytest.raises(ReconciliationConflictException):
        restored.observe(replace(evidence, evidence_id=uuid4()))

    with pytest.raises(ReconciliationConflictException):
        restored.observe(replace(result, decided_at=NOW + timedelta(seconds=1)))

    with pytest.raises(ReconciliationConflictException):
        restored.observe(replace(result, evidence_version=AggregateVersion(2)))

    if isinstance(result, MemberReconciliationRejectedDomainEvent):
        with pytest.raises(ReconciliationConflictException):
            restored.observe(replace(result, reason="different_reason"))

    other = (
        MemberReconciliationUnchangedDomainEvent
        if isinstance(result, MemberReconciliationAcceptedDomainEvent)
        else MemberReconciliationAcceptedDomainEvent
    )

    with pytest.raises(ReconciliationConflictException):
        restored.observe(
            other(
                aggregate_id=opened.aggregate_id,
                key=opened.key,
                decision_id=opened.decision_id,
                decided_at=NOW,
                review_version=AggregateVersion(2),
                evidence_version=AggregateVersion(1),
            )
        )

    duplicate = replace(result, aggregate_version=AggregateVersion(4))
    with pytest.raises(ReconciliationConflictException):
        MemberReconciliationAggregate.rehydrate([*history, duplicate])


def test_review_rejects_changed_target_and_foreign_evidence(
    opened: MemberReconciliationOpenedDomainEvent,
    evidence: MemberReconciliationEvidenceAddedDomainEvent,
) -> None:
    review = MemberReconciliationAggregate(id=opened.aggregate_id)
    review.observe(opened)
    review.observe(evidence)

    proposal = opened.proposal

    for changed in (
        replace(proposal, fact_id=uuid4()),
        replace(proposal, expected_version=AggregateVersion(8)),
        replace(proposal, evidence_ids=review.evidence_ids),
        replace(proposal, action=RevisionAction.COMPLETE_ROLE_ENDINGS),
        replace(proposal, occurred_at=NOW - timedelta(seconds=1)),
    ):
        with pytest.raises(ReconciliationConflictException):
            review.observe(replace(opened, proposal=changed))

    with pytest.raises(ReconciliationConflictException):
        review.observe(replace(evidence, decision_id=uuid4()))

    with pytest.raises(ReconciliationConflictException):
        review.observe(
            replace(evidence, key=replace(opened.key, user_id=UserDiscordIdValue("99")))
        )

    with pytest.raises(DifferentAggregatesEventsInStreamException):
        review.observe(replace(evidence, aggregate_id=review.new_stream_id()))

    assert review.pull_events() == [opened, evidence]


def test_review_requires_opening_and_unique_stored_evidence(
    opened: MemberReconciliationOpenedDomainEvent,
    evidence: MemberReconciliationEvidenceAddedDomainEvent,
    result: MemberReconciliationFinishedDomainEvent,
) -> None:
    review = MemberReconciliationAggregate(id=opened.aggregate_id)

    for event in (evidence, result):
        with pytest.raises(InvalidReconciliationEventException):
            review.observe(event)

    review.observe(opened)
    review.observe(evidence)
    duplicate = replace(evidence, aggregate_version=AggregateVersion(3))

    with pytest.raises(InvalidReconciliationEventException):
        MemberReconciliationAggregate.rehydrate([opened, evidence, duplicate])

    invalid = (
        replace(result, reason=" ")
        if isinstance(result, MemberReconciliationRejectedDomainEvent)
        else replace(result, decided_at=NOW - timedelta(seconds=1))
    )

    with pytest.raises(InvalidReconciliationEventException):
        review.observe(invalid)

    assert review.result is None
    assert review.current_version == AggregateVersion(2)


def test_proposal_requires_evidence_version_and_action_specific_time(
    opened: MemberReconciliationOpenedDomainEvent,
) -> None:
    proposal = opened.proposal

    with pytest.raises(InvalidRevisionProposalException):
        replace(proposal, evidence_ids=frozenset())

    with pytest.raises(InvalidRevisionProposalException):
        replace(proposal, expected_version=AggregateVersion.initial())

    with pytest.raises(InvalidRevisionProposalException):
        replace(proposal, action=RevisionAction.RETRACT)

    for action in (RevisionAction.CORRECT, RevisionAction.COMPLETE_ROLE_ENDINGS):
        with pytest.raises(InvalidRevisionProposalException):
            replace(proposal, action=action, occurred_at=None)

    withdrawal = replace(proposal, action=RevisionAction.RETRACT, occurred_at=None)
    assert withdrawal.occurred_at is None
