from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest

from src.domain.aggregates.exception import DifferentAggregatesEventsInStreamException
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_evidence.exception import (
    InvalidMemberEvidenceEventException,
    MemberEvidenceConflictException,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey, Source
from src.domain.values.member.reconciliation import MemberJoinEvidence
from src.domain.values.user import UserDiscordIdValue
from tests.factories.history import observation


@pytest.fixture
def observed(member_key: MemberKey) -> MemberJoinTimeObservedDomainEvent:
    first = observation(member_key, 5)

    return MemberJoinTimeObservedDomainEvent(
        aggregate_id=MemberEvidenceAggregate.new_stream_id(),
        key=member_key,
        evidence=MemberJoinEvidence(
            observation=first,
            joined_at=first.observed_at - timedelta(days=1),
        ),
    )


@pytest.fixture
def invalidated(
    observed: MemberJoinTimeObservedDomainEvent,
) -> MemberEvidenceInvalidatedDomainEvent:
    return MemberEvidenceInvalidatedDomainEvent(
        aggregate_id=observed.aggregate_id,
        key=observed.key,
        observation_id=observed.evidence.observation.observation_id,
        reason="incorrect_source",
    )


def test_deduplicate_by_source_and_time_without_membership(
    observed: MemberJoinTimeObservedDomainEvent,
) -> None:
    stream = MemberEvidenceAggregate(id=observed.aggregate_id)
    stream.observe(observed)
    stream.observe(replace(observed))

    for position in range(6, 106):
        same = replace(
            observed.evidence, observation=observation(observed.key, position)
        )
        stream.observe(replace(observed, evidence=same))

    assert stream.active == (observed.evidence,)
    assert stream.pull_events() == [observed]

    another_source = replace(
        observed.evidence,
        observation=replace(observation(observed.key, 4), source=Source.RECONCILIATION),
    )
    different_time = replace(
        observed.evidence,
        observation=observation(observed.key, 3),
        joined_at=observed.evidence.joined_at - timedelta(seconds=1),
    )

    for evidence in (another_source, different_time):
        stream.observe(replace(observed, evidence=evidence))

    assert stream.active == (observed.evidence, another_source, different_time)
    assert stream.current_version == AggregateVersion(3)


def test_invalidation_preserves_identity_and_allows_new_observation(
    observed: MemberJoinTimeObservedDomainEvent,
    invalidated: MemberEvidenceInvalidatedDomainEvent,
) -> None:
    stream = MemberEvidenceAggregate(id=observed.aggregate_id)
    stream.observe(observed)
    stream.observe(invalidated)

    assert stream.active == ()
    events = stream.pull_events()
    restored = MemberEvidenceAggregate.rehydrate(events)

    restored.observe(replace(observed))
    restored.observe(replace(invalidated))

    assert restored.active == ()
    assert restored.pull_events() == []

    with pytest.raises(MemberEvidenceConflictException):
        restored.observe(replace(invalidated, reason="different_reason"))

    later = replace(observed.evidence, observation=observation(observed.key, 9))
    restored.observe(replace(observed, evidence=later))
    restored.observe(replace(invalidated))

    replay = MemberEvidenceAggregate.rehydrate(events + restored.pull_events())
    assert replay.active == (later,)
    assert replay.loaded_version == AggregateVersion(3)
    assert replay.pull_events() == []


def test_reject_conflicts_before_deduplication(
    observed: MemberJoinTimeObservedDomainEvent,
    invalidated: MemberEvidenceInvalidatedDomainEvent,
) -> None:
    stream = MemberEvidenceAggregate(id=observed.aggregate_id)
    other = replace(observed.key, user_id=UserDiscordIdValue("999"))

    with pytest.raises(MemberEvidenceConflictException):
        stream.observe(replace(observed, key=other))

    stream.observe(observed)
    changed = replace(
        observed.evidence,
        observation=replace(observed.evidence.observation, position=42),
    )

    with pytest.raises(DifferentAggregatesEventsInStreamException):
        stream.observe(replace(observed, aggregate_id=stream.new_stream_id()))

    with pytest.raises(MemberEvidenceConflictException):
        stream.observe(replace(invalidated, key=other))

    for event in (observed, invalidated):
        stream.observe(event)

        with pytest.raises(MemberEvidenceConflictException):
            stream.observe(replace(observed, evidence=changed))

    assert stream.pull_events() == [observed, invalidated]


def test_reject_unknown_or_unexplained_invalidation(
    observed: MemberJoinTimeObservedDomainEvent,
    invalidated: MemberEvidenceInvalidatedDomainEvent,
) -> None:
    stream = MemberEvidenceAggregate(id=observed.aggregate_id)

    with pytest.raises(InvalidMemberEvidenceEventException):
        stream.observe(invalidated)

    stream.observe(observed)

    for event in (
        replace(invalidated, observation_id=uuid4()),
        replace(invalidated, reason=" "),
    ):
        with pytest.raises(InvalidMemberEvidenceEventException):
            stream.observe(event)

    assert stream.active == (observed.evidence,)
    assert stream.pull_events() == [observed]


def test_replay_rejects_stored_duplicates(
    observed: MemberJoinTimeObservedDomainEvent,
    invalidated: MemberEvidenceInvalidatedDomainEvent,
) -> None:
    stream = MemberEvidenceAggregate(id=observed.aggregate_id)
    stream.observe(observed)
    stream.observe(invalidated)

    same = replace(observed.evidence, observation=observation(observed.key, 6))

    for evidence in (observed.evidence, same):
        duplicate = replace(
            observed, evidence=evidence, aggregate_version=AggregateVersion(2)
        )

        with pytest.raises(InvalidMemberEvidenceEventException):
            MemberEvidenceAggregate.rehydrate([observed, duplicate])

    duplicate_invalidation = replace(invalidated, aggregate_version=AggregateVersion(3))

    with pytest.raises(InvalidMemberEvidenceEventException):
        MemberEvidenceAggregate.rehydrate(
            [observed, invalidated, duplicate_invalidation]
        )


@pytest.fixture
def presence(
    observed: MemberJoinTimeObservedDomainEvent,
) -> MemberPresenceConfirmedDomainEvent:
    return MemberPresenceConfirmedDomainEvent(
        aggregate_id=observed.aggregate_id,
        key=observed.key,
        original_observation_id=observed.evidence.observation.observation_id,
        membership_id=uuid4(),
        evidence=replace(observed.evidence, observation=observation(observed.key, 6)),
    )


def test_confirm_once_per_original_and_period(
    observed: MemberJoinTimeObservedDomainEvent,
    presence: MemberPresenceConfirmedDomainEvent,
    invalidated: MemberEvidenceInvalidatedDomainEvent,
) -> None:
    stream = MemberEvidenceAggregate(id=observed.aggregate_id)
    stream.observe(observed)
    stream.observe(presence)
    stream.observe(replace(presence))
    stream.observe(replace(observed, evidence=presence.evidence))
    link = (presence.original_observation_id, presence.membership_id)

    for position in range(7, 107):
        repeat = replace(
            presence.evidence, observation=observation(observed.key, position)
        )
        stream.observe(replace(presence, evidence=repeat))

    assert stream.active == (observed.evidence,)
    assert stream.confirmed == {link: presence.evidence}
    assert stream.current_version == AggregateVersion(2)

    with pytest.raises(MemberEvidenceConflictException):
        stream.observe(replace(presence, membership_id=uuid4()))

    with pytest.raises(MemberEvidenceConflictException):
        stream.observe(replace(presence, original_observation_id=uuid4()))

    events = stream.pull_events()
    restored = MemberEvidenceAggregate.rehydrate(events)
    assert restored.confirmed == stream.confirmed
    assert restored.pull_events() == []

    restored.observe(invalidated)
    restored.observe(replace(presence))
    assert restored.confirmed == {}
    assert restored.active == ()
    assert restored.pull_events() == [invalidated]

    with pytest.raises(InvalidMemberEvidenceEventException):
        MemberEvidenceAggregate.rehydrate(
            [*events, replace(presence, aggregate_version=AggregateVersion(3))]
        )


def test_invalidate_only_confirmation_and_replace_with_new_observation(
    observed: MemberJoinTimeObservedDomainEvent,
    presence: MemberPresenceConfirmedDomainEvent,
    invalidated: MemberEvidenceInvalidatedDomainEvent,
) -> None:
    stream = MemberEvidenceAggregate(id=observed.aggregate_id)
    stream.observe(observed)
    stream.observe(presence)
    withdrawal = replace(
        invalidated, observation_id=presence.evidence.observation.observation_id
    )
    stream.observe(withdrawal)
    stream.observe(replace(presence))

    assert stream.confirmed == {}
    assert stream.active == (observed.evidence,)

    replacement = replace(presence.evidence, observation=observation(observed.key, 7))
    stream.observe(replace(presence, evidence=replacement))
    stream.observe(replace(withdrawal))

    restored = MemberEvidenceAggregate.rehydrate(stream.pull_events())
    assert restored.confirmed == {
        (presence.original_observation_id, presence.membership_id): replacement
    }
    assert restored.loaded_version == AggregateVersion(4)


def test_confirmation_requires_matching_active_join(
    observed: MemberJoinTimeObservedDomainEvent,
    presence: MemberPresenceConfirmedDomainEvent,
) -> None:
    stream = MemberEvidenceAggregate(id=observed.aggregate_id)

    with pytest.raises(InvalidMemberEvidenceEventException):
        stream.observe(presence)

    stream.observe(observed)
    evidence = presence.evidence
    other_source = replace(evidence.observation, source=Source.RECONCILIATION)
    for invalid in (
        replace(presence, original_observation_id=uuid4()),
        replace(presence, evidence=replace(evidence, observation=other_source)),
        replace(
            presence,
            evidence=replace(
                evidence, joined_at=evidence.joined_at - timedelta(days=1)
            ),
        ),
    ):
        with pytest.raises(InvalidMemberEvidenceEventException):
            stream.observe(invalid)

    assert stream.pull_events() == [observed]
