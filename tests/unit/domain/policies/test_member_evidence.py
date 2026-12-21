from dataclasses import replace
from datetime import datetime, timedelta
from uuid import UUID, uuid4

import pytest

from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_evidence.exception import (
    MemberEvidenceConflictException,
)
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    ReconciliationConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDomainEvent,
    GuildMemberLeftDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.member_evidence import MemberEvidenceEventFactory
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.policies.member_evidence import EvidenceVerdict, MemberEvidencePolicy
from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey, Source
from src.domain.values.member.exception import InvalidJoinEvidenceException
from src.domain.values.member.reconciliation import (
    MemberJoinEvidence,
    MemberRevisionProposal,
    MemberTimeSupport,
    RevisionAction,
)
from src.domain.values.user import UserDiscordIdValue
from tests.factories.history import observation, roles


@pytest.fixture
def history(member: GuildMemberAggregate, member_key: MemberKey) -> list[DomainEvent]:
    for position, assigned in ((4, roles()), (6, roles("33"))):
        for event in MemberEventFactory.from_observation(
            member, observation(member_key, position), joined=False, roles=assigned
        ):
            member.observe(event)

    assert member.membership_id is not None

    for event in MemberEventFactory.departure(
        member, observation(member_key, 9), member.membership_id
    ):
        member.observe(event)

    return member.pull_events()


def _review(
    history: list[DomainEvent],
    target: DomainEvent,
    at: datetime | None,
    *ids: UUID,
    action: RevisionAction = RevisionAction.CORRECT,
) -> MemberReconciliationAggregate:
    assert isinstance(target, GuildMemberDomainEvent)
    review = MemberReconciliationAggregate(
        id=MemberReconciliationAggregate.new_stream_id()
    )
    review.observe(
        MemberReconciliationOpenedDomainEvent(
            aggregate_id=review.id,
            decision_id=uuid7_native(),
            key=target.observation.key,
            proposal=MemberRevisionProposal(
                fact_id=target.id,
                expected_version=AggregateVersion(len(history)),
                action=action,
                evidence_ids=frozenset(ids),
                occurred_at=at,
            ),
        )
    )
    review.pull_events()

    return review


def test_join_requires_linked_observation_and_consistent_discord_time(
    evidence_policy: MemberEvidencePolicy,
    history: list[DomainEvent],
    member_key: MemberKey,
) -> None:
    opening, _, assignment, _, left = history
    assert isinstance(assignment, GuildMemberDomainEvent)
    assert isinstance(left, GuildMemberLeftDomainEvent)
    at = observation(member_key, 2).observed_at
    evidence = MemberJoinEvidence(observation=assignment.observation, joined_at=at)
    review = _review(history, opening, at, assignment.observation.observation_id)
    evaluate = evidence_policy.evaluate

    assert evaluate(review, history) is EvidenceVerdict.PENDING
    assert evaluate(review, history, joins=[evidence]) is EvidenceVerdict.ACCEPTED
    assert review.result is None
    assert review.pull_events() == []

    different = replace(evidence, joined_at=at + timedelta(seconds=1))
    assert (
        evaluate(review, history, joins=[different, evidence])
        is EvidenceVerdict.PENDING
    )

    changed = replace(evidence, observation=replace(assignment.observation, position=5))
    assert evaluate(review, history, joins=[changed]) is EvidenceVerdict.PENDING

    departure = _review(history, opening, at, left.observation.observation_id)
    unrelated = replace(evidence, observation=left.observation)
    assert evaluate(departure, history, joins=[unrelated]) is EvidenceVerdict.PENDING

    with pytest.raises(ReconciliationConflictException):
        evaluate(review, history, joins=[unrelated])

    with pytest.raises(ReconciliationConflictException):
        evaluate(review, history[:-1])

    assert review.decision_id is not None
    review.observe(
        MemberReconciliationEvidenceAddedDomainEvent(
            aggregate_id=review.id,
            key=member_key,
            decision_id=review.decision_id,
            evidence_id=uuid4(),
        )
    )
    assert evaluate(review, history, joins=[evidence]) is EvidenceVerdict.PENDING


def test_join_does_not_cross_periods_or_members(
    evidence_policy: MemberEvidencePolicy,
    history: list[DomainEvent],
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    returned = observation(member_key, 11)
    member.observe(
        MemberEventFactory.opening(member.id, returned, joined=True, joined_at=None)
    )
    history.extend(member.pull_events())
    at = observation(member_key, 2).observed_at
    review = _review(history, history[0], at, returned.observation_id)
    join = MemberJoinEvidence(observation=returned, joined_at=at)

    assert (
        evidence_policy.evaluate(review, history, joins=[join])
        is EvidenceVerdict.PENDING
    )

    foreign = replace(member_key, user_id=UserDiscordIdValue("77"))
    with pytest.raises(ReconciliationConflictException):
        evidence_policy.evaluate(
            review,
            history,
            joins=[replace(join, observation=replace(returned, key=foreign))],
        )

    with pytest.raises(InvalidJoinEvidenceException):
        replace(join, observation=replace(returned, source=Source.AUDIT))

    with pytest.raises(InvalidJoinEvidenceException):
        replace(join, joined_at=returned.observed_at + timedelta(seconds=1))


def test_audit_and_receipt_time_do_not_authorize_corrections_or_retractions(
    evidence_policy: MemberEvidencePolicy,
    history: list[DomainEvent],
) -> None:
    opening, _, assignment, ending, left = history
    assert isinstance(left, GuildMemberLeftDomainEvent)
    at = left.observation.observed_at
    evaluate = evidence_policy.evaluate

    for fact in (assignment, left):
        assert isinstance(fact, GuildMemberDomainEvent)
        for identity in (uuid4(), fact.observation.observation_id):
            review = _review(history, fact, fact.observation.observed_at, identity)
            assert evaluate(review, history) is EvidenceVerdict.PENDING

    withdrawal = _review(history, opening, None, uuid4(), action=RevisionAction.RETRACT)
    assert evaluate(withdrawal, history) is EvidenceVerdict.PENDING

    direct = _review(history, ending, at, uuid4())
    assert evaluate(direct, history) is EvidenceVerdict.REJECTED

    future = _review(history, opening, at, uuid4())
    assert evaluate(future, history) is EvidenceVerdict.REJECTED


def test_role_endings_require_the_current_departure_confirmation(
    evidence_policy: MemberEvidencePolicy,
    history: list[DomainEvent],
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    left = history[-1]
    assert isinstance(left, GuildMemberLeftDomainEvent)
    at = observation(member_key, 8).observed_at
    action = RevisionAction.COMPLETE_ROLE_ENDINGS
    evaluate = evidence_policy.evaluate
    original = left.observation.observation_id
    unknown = _review(history, left, at, original, action=action)
    assert evaluate(unknown, history) is EvidenceVerdict.PENDING

    confirmation = observation(member_key, 10)
    member.observe(
        MemberFactTimeConfirmedDomainEvent(
            aggregate_id=member.id,
            membership_id=left.membership_id,
            observation=confirmation,
            fact_id=left.id,
            occurred_at=at,
            revision=2,
        )
    )
    history.extend(member.pull_events())
    current = confirmation.observation_id
    review = _review(history, left, at, original, action=action)
    assert evaluate(review, history) is EvidenceVerdict.PENDING
    assert review.decision_id is not None

    review.observe(
        MemberReconciliationEvidenceAddedDomainEvent(
            aggregate_id=review.id,
            key=member_key,
            decision_id=review.decision_id,
            evidence_id=current,
        )
    )
    assert evaluate(review, history) is EvidenceVerdict.ACCEPTED
    stream = MemberEvidenceAggregate(id=MemberEvidenceAggregate.new_stream_id())
    assert evidence_policy.assess(review, history, stream=stream) == {
        MemberTimeSupport(
            observation_id=current,
            departure_time_event_id=history[-1].id,
            fact_ids=frozenset({left.id}),
        )
    }
    assert (
        evaluate(_review(history, left, at, current), history)
        is EvidenceVerdict.UNCHANGED
    )

    conflict = _review(history, left, at - timedelta(seconds=1), current, action=action)
    assert evaluate(conflict, history) is EvidenceVerdict.PENDING

    evidence = replace(observation(member_key, 12), source=Source.RECONCILIATION)
    for event in MemberRevisionFactory.complete_role_endings(
        history, left.id, evidence, occurred_at=at
    ):
        member.observe(event)

    history.extend(member.pull_events())
    finished = _review(history, left, at, current, action=action)
    assert evaluate(finished, history) is EvidenceVerdict.UNCHANGED

    with pytest.raises(ReconciliationConflictException):
        evaluate(review, history)


def test_retracted_role_cannot_anchor_join_evidence(
    evidence_policy: MemberEvidencePolicy,
    history: list[DomainEvent],
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    opening, _, assignment, _, _ = history
    assert isinstance(assignment, GuildMemberDomainEvent)
    correction = replace(observation(member_key, 10), source=Source.RECONCILIATION)

    for event in MemberRevisionFactory.retraction(history, assignment.id, correction):
        member.observe(event)

    history.extend(member.pull_events())
    at = observation(member_key, 2).observed_at
    join = MemberJoinEvidence(observation=assignment.observation, joined_at=at)
    identity = assignment.observation.observation_id
    review = _review(history, opening, at, identity)

    assert (
        evidence_policy.evaluate(review, history, joins=[join])
        is EvidenceVerdict.PENDING
    )

    withdrawn = _review(history, assignment, at, identity)
    assert evidence_policy.evaluate(withdrawn, history) is EvidenceVerdict.REJECTED


def test_review_uses_only_active_recorded_observations(
    evidence_policy: MemberEvidencePolicy,
    history: list[DomainEvent],
    member_key: MemberKey,
) -> None:
    opening, _, assignment, _, _ = history
    assert isinstance(assignment, GuildMemberDomainEvent)

    at = observation(member_key, 2).observed_at
    identity = assignment.observation.observation_id
    review = _review(history, opening, at, identity)
    stream = MemberEvidenceAggregate(id=MemberEvidenceAggregate.new_stream_id())
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id,
            key=member_key,
            evidence=MemberJoinEvidence(
                observation=assignment.observation, joined_at=at
            ),
        )
    )

    assert (
        evidence_policy.evaluate(review, history, joins=stream.active)
        is EvidenceVerdict.ACCEPTED
    )

    stream.observe(
        MemberEvidenceInvalidatedDomainEvent(
            aggregate_id=stream.id,
            key=member_key,
            observation_id=identity,
            reason="incorrect_source",
        )
    )
    restored = MemberEvidenceAggregate.rehydrate(stream.pull_events())

    assert (
        evidence_policy.evaluate(review, history, joins=restored.active)
        is EvidenceVerdict.PENDING
    )


def test_repeated_join_preserves_its_own_presence_reference(
    evidence_policy: MemberEvidencePolicy,
    history: list[DomainEvent],
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    opening, _, assignment, _, left = history
    assert isinstance(assignment, GuildMemberDomainEvent)
    assert isinstance(left, GuildMemberLeftDomainEvent)
    at = observation(member_key, 2).observed_at
    original = MemberJoinEvidence(observation=observation(member_key, 5), joined_at=at)
    repeated = replace(original, observation=assignment.observation)
    stream = MemberEvidenceAggregate(id=MemberEvidenceAggregate.new_stream_id())
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id,
            key=member_key,
            evidence=original,
        )
    )
    factory = MemberEvidenceEventFactory.presence
    review = _review(history, opening, at, assignment.observation.observation_id)

    assert evidence_policy.select_joins(review, stream) == ()
    assert factory(stream, history, membership_id=opening.id, evidence=original) is None
    assert factory(stream, history, membership_id=uuid4(), evidence=repeated) is None
    assert (
        factory(
            stream,
            history,
            membership_id=opening.id,
            evidence=replace(repeated, observation=left.observation),
        )
        is None
    )

    event = factory(stream, history, membership_id=opening.id, evidence=repeated)
    assert isinstance(event, MemberPresenceConfirmedDomainEvent)
    assert event.original_observation_id == original.observation.observation_id
    stream.observe(event)
    restored = MemberEvidenceAggregate.rehydrate(stream.pull_events())
    joins = evidence_policy.select_joins(review, restored)

    assert joins == (repeated,)
    assert (
        evidence_policy.evaluate(review, history, joins=joins)
        is EvidenceVerdict.ACCEPTED
    )

    unlinked = _review(history, opening, at, original.observation.observation_id)
    assert (
        evidence_policy.evaluate(
            unlinked, history, joins=evidence_policy.select_joins(unlinked, restored)
        )
        is EvidenceVerdict.PENDING
    )

    correction = replace(observation(member_key, 10), source=Source.RECONCILIATION)
    for revision in MemberRevisionFactory.retraction(
        history, assignment.id, correction
    ):
        member.observe(revision)

    history.extend(member.pull_events())
    revised = _review(history, opening, at, assignment.observation.observation_id)
    assert (
        factory(restored, history, membership_id=opening.id, evidence=repeated) is None
    )
    assert (
        evidence_policy.evaluate(
            revised, history, joins=evidence_policy.select_joins(revised, restored)
        )
        is EvidenceVerdict.PENDING
    )


def test_presence_does_not_cross_streams_or_periods(
    history: list[DomainEvent],
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    opening, _, assignment, _, _ = history
    assert isinstance(assignment, GuildMemberDomainEvent)
    stream = MemberEvidenceAggregate(id=MemberEvidenceAggregate.new_stream_id())
    original = MemberJoinEvidence(
        observation=observation(member_key, 5),
        joined_at=observation(member_key, 2).observed_at,
    )
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id, key=member_key, evidence=original
        )
    )
    repeated = replace(original, observation=assignment.observation)
    factory = MemberEvidenceEventFactory.presence
    returned = MemberEventFactory.opening(
        member.id, observation(member_key, 11), joined=True, joined_at=None
    )
    member.observe(returned)
    history.extend(member.pull_events())

    assert (
        factory(stream, history, membership_id=returned.id, evidence=repeated) is None
    )
    assert (
        factory(
            stream,
            history,
            membership_id=opening.id,
            evidence=replace(original, observation=returned.observation),
        )
        is None
    )

    with pytest.raises(ReconciliationConflictException):
        factory(stream, history[1:], membership_id=opening.id, evidence=repeated)

    mixed = list(history)
    mixed[2] = replace(assignment, aggregate_id=member.new_stream_id())

    with pytest.raises(ReconciliationConflictException):
        factory(stream, mixed, membership_id=opening.id, evidence=repeated)


def test_presence_is_released_only_after_last_supporting_fact_is_retracted(
    evidence_policy: MemberEvidencePolicy,
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    seen = observation(member_key, 6)
    for source, assigned in (
        (observation(member_key, 4), roles()),
        (seen, roles("33", "44")),
        (observation(member_key, 7), roles()),
    ):
        for event in MemberEventFactory.from_observation(
            member, source, joined=False, roles=assigned
        ):
            member.observe(event)

    history = member.pull_events()
    opening, _, first, second, *_ = history
    stream = MemberEvidenceAggregate(id=MemberEvidenceAggregate.new_stream_id())
    original = MemberJoinEvidence(
        observation=observation(member_key, 5),
        joined_at=observation(member_key, 2).observed_at,
    )
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id, key=member_key, evidence=original
        )
    )
    confirmation = MemberEvidenceEventFactory.presence(
        stream,
        history,
        membership_id=opening.id,
        evidence=replace(original, observation=seen),
    )
    assert confirmation is not None
    stream.observe(confirmation)

    support = MemberTimeSupport(
        observation_id=seen.observation_id,
        original_observation_id=original.observation.observation_id,
        fact_ids=frozenset({first.id, second.id}),
    )
    review = _review(history, opening, original.joined_at, seen.observation_id)
    assert evidence_policy.assess(review, history, stream=stream) == {support}

    invalidate = MemberEvidenceEventFactory.invalidations_after_retraction

    for position, fact in enumerate((first, second), 8):
        correction = replace(
            observation(member_key, position), source=Source.RECONCILIATION
        )
        for revision in MemberRevisionFactory.retraction(history, fact.id, correction):
            member.observe(revision)

        history.extend(member.pull_events())
        events = invalidate(
            stream,
            history,
            expected_member_version=member.current_version,
            expected_evidence_version=stream.current_version,
        )

        review = _review(history, opening, original.joined_at, seen.observation_id)
        assessment = evidence_policy.assess(review, history, stream=stream)

        if fact is first:
            assert assessment == {replace(support, fact_ids=frozenset({second.id}))}
            assert events == ()
            continue

        assert assessment is EvidenceVerdict.PENDING
        (withdrawal,) = events
        assert withdrawal.observation_id == seen.observation_id
        assert withdrawal.reason == "presence_facts_retracted"
        stream.observe(withdrawal)

    restored = MemberEvidenceAggregate.rehydrate(stream.pull_events())
    assert restored.active == (original,)
    assert restored.confirmed == {}
    assert (
        invalidate(
            restored,
            history,
            expected_member_version=member.current_version,
            expected_evidence_version=restored.current_version,
        )
        == ()
    )

    for member_version, evidence_version in (
        (member.current_version.bump(), restored.current_version),
        (member.current_version, stream.current_version.bump()),
    ):
        with pytest.raises(MemberEvidenceConflictException):
            invalidate(
                restored,
                history,
                expected_member_version=member_version,
                expected_evidence_version=evidence_version,
            )

    later = observation(member_key, 10)
    for event in MemberEventFactory.from_observation(
        member, later, joined=False, roles=roles("55")
    ):
        member.observe(event)

    history.extend(member.pull_events())
    replacement = MemberEvidenceEventFactory.presence(
        restored,
        history,
        membership_id=opening.id,
        evidence=replace(original, observation=later),
    )
    assert replacement is not None
    restored.observe(replacement)
    assert tuple(restored.confirmed.values()) == (replacement.evidence,)
