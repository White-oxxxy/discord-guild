from dataclasses import replace
from datetime import timedelta
from uuid import UUID, uuid4

import pytest

from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    InvalidReconciliationEventException,
    ReconciliationConflictException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberOpeningDomainEvent,
    MemberFactTimeRevokedDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReassessmentTriggeredDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
    MemberReconciliationUnchangedDomainEvent,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.member_evidence import MemberEvidenceEventFactory
from src.domain.factories.member_reassessment import MemberReassessmentFactory
from src.domain.factories.member_reconciliation import MemberReconciliationEventFactory
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.policies.member_reassessment import (
    MemberReassessmentPolicy,
    ReassessmentVerdict,
)
from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey, Source
from src.domain.values.member.reconciliation import (
    MemberJoinEvidence,
    MemberReconciliationReference,
    MemberRevisionProposal,
    MemberTimeSupport,
    RevisionAction,
)
from tests.factories.history import observation, roles


@pytest.fixture
def stream() -> MemberEvidenceAggregate:
    return MemberEvidenceAggregate(id=MemberEvidenceAggregate.new_stream_id())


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
    stream: MemberEvidenceAggregate,
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
) -> None:
    seen = opening.observation
    review = _open(seen.key, proposal)
    initial = review.pull_events()
    decide = factory.from_evidence

    assert (
        decide(
            review,
            [opening],
            decided_at=seen.observed_at,
            stream=stream,
            expected_review_version=AggregateVersion(1),
            expected_evidence_version=AggregateVersion(0),
        )
        is None
    )
    assert proposal.occurred_at is not None
    evidence = MemberJoinEvidence(observation=seen, joined_at=proposal.occurred_at)
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id, key=seen.key, evidence=evidence
        )
    )

    for review_version, evidence_version in ((1, 0), (2, 1)):
        with pytest.raises(ReconciliationConflictException):
            decide(
                review,
                [opening],
                decided_at=seen.observed_at,
                stream=stream,
                expected_review_version=AggregateVersion(review_version),
                expected_evidence_version=AggregateVersion(evidence_version),
            )

    event = decide(
        review,
        [opening],
        decided_at=seen.observed_at,
        stream=stream,
        expected_review_version=AggregateVersion(1),
        expected_evidence_version=AggregateVersion(1),
    )

    assert isinstance(event, MemberReconciliationAcceptedDomainEvent)
    support = MemberTimeSupport(
        observation_id=seen.observation_id,
        original_observation_id=seen.observation_id,
        fact_ids=frozenset({opening.id}),
    )
    assert event.supports == frozenset({support})
    assert event.aggregate_id == review.id
    assert event.member_version == opening.aggregate_version
    assert event.review_version == review.current_version
    assert event.evidence_version == stream.current_version
    assert event.key == seen.key
    assert event.decision_id == review.decision_id
    assert event.decided_at == seen.observed_at
    assert opening.occurred_at is None
    assert review.result is None
    assert review.pull_events() == []

    unrelated = replace(support, observation_id=uuid4())

    for invalid in (frozenset(), frozenset({unrelated})):
        with pytest.raises(InvalidReconciliationEventException):
            review.observe(replace(event, supports=invalid))

    with pytest.raises(InvalidReconciliationEventException):
        review.observe(replace(event, member_version=AggregateVersion(0)))

    review.observe(event)
    restored = MemberReconciliationAggregate.rehydrate(
        [*initial, *review.pull_events()]
    )
    assert restored.result == event
    restored.observe(replace(event))

    with pytest.raises(ReconciliationConflictException):
        restored.observe(replace(event, member_version=AggregateVersion(2)))

    changed = replace(support, original_observation_id=uuid4())

    with pytest.raises(ReconciliationConflictException):
        restored.observe(replace(event, supports=frozenset({changed})))

    assert restored.pull_events() == []

    with pytest.raises(ReconciliationConflictException):
        decide(
            restored,
            [opening],
            decided_at=seen.observed_at,
            stream=stream,
            expected_review_version=AggregateVersion(1),
            expected_evidence_version=AggregateVersion(1),
        )


def test_matching_known_time_finishes_review_without_correction(
    factory: MemberReconciliationEventFactory,
    stream: MemberEvidenceAggregate,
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
    event = factory.from_evidence(
        review,
        [known],
        decided_at=seen.observed_at,
        stream=stream,
        expected_review_version=AggregateVersion(1),
        expected_evidence_version=AggregateVersion(0),
    )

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
    stream: MemberEvidenceAggregate,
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
        review,
        [opening],
        decided_at=seen.observed_at + timedelta(seconds=2),
        stream=stream,
        expected_review_version=AggregateVersion(1),
        expected_evidence_version=AggregateVersion(0),
    )

    assert isinstance(event, MemberReconciliationRejectedDomainEvent)
    assert event.reason == reason

    review.observe(event)
    restored = MemberReconciliationAggregate.rehydrate(review.pull_events())
    assert restored.result == event


def test_version_conflict_does_not_close_review(
    factory: MemberReconciliationEventFactory,
    stream: MemberEvidenceAggregate,
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
) -> None:
    seen = opening.observation
    review = _open(
        seen.key, replace(proposal, expected_version=proposal.expected_version.bump())
    )

    with pytest.raises(ReconciliationConflictException):
        factory.from_evidence(
            review,
            [opening],
            decided_at=seen.observed_at,
            stream=stream,
            expected_review_version=AggregateVersion(1),
            expected_evidence_version=AggregateVersion(0),
        )

    assert review.result is None


def test_reassess_join_only_after_loss_of_last_support(
    member: GuildMemberAggregate,
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
    stream: MemberEvidenceAggregate,
    evidence_policy: MemberEvidencePolicy,
    factory: MemberReconciliationEventFactory,
) -> None:
    seen = opening.observation
    key = seen.key
    review = _open(key, proposal)
    assert proposal.occurred_at is not None
    evidence = MemberJoinEvidence(observation=seen, joined_at=proposal.occurred_at)
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id, key=key, evidence=evidence
        )
    )
    result = factory.from_evidence(
        review,
        [opening],
        decided_at=seen.observed_at,
        stream=stream,
        expected_review_version=review.current_version,
        expected_evidence_version=stream.current_version,
    )
    assert isinstance(result, MemberReconciliationAcceptedDomainEvent)
    review.observe(result)
    decisions = review.pull_events()
    applied = MemberRevisionFactory.correction(
        [opening],
        opening.id,
        replace(seen, observation_id=result.id, source=Source.RECONCILIATION),
        occurred_at=proposal.occurred_at,
    )
    assert applied is not None
    member.observe(applied)
    history = member.pull_events()

    invalidated = MemberEvidenceInvalidatedDomainEvent(
        aggregate_id=stream.id,
        key=key,
        observation_id=seen.observation_id,
        reason="withdrawn",
    )
    stream.observe(invalidated)
    sources = stream.pull_events()
    reassess = MemberReassessmentFactory(
        _policy=MemberReassessmentPolicy(_evidence=evidence_policy)
    ).after_loss

    def assess(
        trigger: UUID = invalidated.id,
    ) -> (
        tuple[MemberFactTimeRevokedDomainEvent, MemberReassessmentOpenedDomainEvent]
        | ReassessmentVerdict
    ):
        return reassess(
            decisions,
            history,
            sources,
            trigger_event_id=trigger,
            decided_at=seen.observed_at,
            expected_member_version=member.current_version,
            expected_evidence_version=stream.current_version,
            expected_review_version=review.current_version,
        )

    with pytest.raises(ReconciliationConflictException):
        assess(uuid4())

    result.member_version = None
    assert isinstance(assess(), tuple)
    result.member_version = AggregateVersion(1)

    saved = result.supports
    result.supports = None
    assert assess() is ReassessmentVerdict.MANUAL
    result.supports = saved

    later = replace(observation(key, 6), source=Source.RECONCILIATION)
    for change in MemberEventFactory.role_changes(
        member, later, opening.id, roles("33")
    ):
        member.observe(change)

    history.extend(member.pull_events())
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id,
            key=key,
            evidence=replace(evidence, observation=later),
        )
    )
    sources.extend(stream.pull_events())
    assert assess() is ReassessmentVerdict.KEEP

    last = replace(
        invalidated,
        observation_id=later.observation_id,
        aggregate_version=AggregateVersion(0),
    )
    stream.observe(last)
    sources.extend(stream.pull_events())
    plan = assess(last.id)
    assert isinstance(plan, tuple)
    revoked, opened = plan
    assert revoked.time_event_id == applied.id
    assert revoked.observation.observation_id == opened.id
    assert opened.decision_id != result.decision_id
    assert opened.decision_id.version == 7
    assert opened.reference.result_event_id == result.id
    assert opened.reference.decision_id == result.decision_id
    assert opened.reference.trigger_event_id == last.id
    assert opened.proposal.expected_version == member.current_version.bump()

    linked = MemberReconciliationAggregate(id=opened.aggregate_id)
    linked.observe(opened)
    restored = MemberReconciliationAggregate.rehydrate(linked.pull_events())

    member.observe(revoked)
    history.extend(member.pull_events())
    assert assess() is ReassessmentVerdict.OBSOLETE
    assert member.joined_at is None
    assert review.result == result
    assert (
        factory.from_evidence(
            restored,
            history,
            decided_at=seen.observed_at,
            stream=stream,
            expected_review_version=restored.current_version,
            expected_evidence_version=stream.current_version,
        )
        is None
    )


def test_reassessment_merges_triggers_only_for_same_result(
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
) -> None:
    key = opening.observation.key
    opened = MemberReassessmentOpenedDomainEvent(
        aggregate_id=MemberReconciliationAggregate.new_stream_id(),
        key=key,
        decision_id=uuid7_native(),
        reference=MemberReconciliationReference(
            decision_id=uuid7_native(),
            result_event_id=uuid7_native(),
            trigger_event_id=uuid7_native(),
        ),
        proposal=proposal,
    )
    linked = MemberReconciliationAggregate(id=opened.aggregate_id)
    linked.observe(opened)
    linked.observe(opened)
    trigger = MemberReassessmentTriggeredDomainEvent(
        aggregate_id=linked.id,
        key=key,
        decision_id=opened.decision_id,
        reference=replace(opened.reference, trigger_event_id=uuid4()),
    )
    linked.observe(trigger)
    linked.observe(trigger)
    assert linked.current_version.value == 2

    with pytest.raises(ReconciliationConflictException):
        linked.observe(
            replace(
                trigger, reference=replace(trigger.reference, result_event_id=uuid4())
            )
        )

    restored = MemberReconciliationAggregate.rehydrate(linked.pull_events())
    assert restored.trigger_ids == {
        opened.reference.trigger_event_id,
        trigger.reference.trigger_event_id,
    }
    assert restored.reference == opened.reference
    assert restored.pull_events() == []


@pytest.mark.parametrize("open_before_roles", [False, True])
@pytest.mark.parametrize("whole_period", [False, True])
def test_reassess_closed_membership_after_group_retraction(
    member: GuildMemberAggregate,
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
    stream: MemberEvidenceAggregate,
    evidence_policy: MemberEvidencePolicy,
    factory: MemberReconciliationEventFactory,
    whole_period: bool,
    open_before_roles: bool,
) -> None:
    key = opening.observation.key
    seen = observation(key, 6)
    first, second = MemberEventFactory.role_changes(
        member, seen, opening.id, roles("33", "44")
    )
    member.observe(first)
    member.observe(second)
    history = member.pull_events()

    assert proposal.occurred_at is not None
    joined = MemberJoinEvidence(observation=seen, joined_at=proposal.occurred_at)
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id, key=key, evidence=joined
        )
    )
    sources = stream.pull_events()
    if open_before_roles:
        review = _open(key, proposal)
        assert review.decision_id is not None
        review.observe(
            MemberReconciliationEvidenceAddedDomainEvent(
                aggregate_id=review.id,
                key=key,
                decision_id=review.decision_id,
                evidence_id=seen.observation_id,
            )
        )

    else:
        review = _open(
            key,
            replace(
                proposal,
                expected_version=member.current_version,
                evidence_ids=frozenset({seen.observation_id}),
            ),
        )

    result = factory.from_evidence(
        review,
        history,
        stream=stream,
        decided_at=seen.observed_at,
        expected_review_version=review.current_version,
        expected_evidence_version=stream.current_version,
    )
    assert isinstance(result, MemberReconciliationAcceptedDomainEvent)
    assert result.supports is not None
    assert review.proposal is not None
    assert review.proposal.expected_version == AggregateVersion(
        1 if open_before_roles else 3
    )
    assert result.member_version == AggregateVersion(3)
    (support,) = result.supports
    assert support.fact_ids == {first.id, second.id}
    review.observe(result)
    decisions = review.pull_events()

    correction = MemberRevisionFactory.correction(
        history,
        opening.id,
        replace(seen, observation_id=result.id, source=Source.RECONCILIATION),
        occurred_at=proposal.occurred_at,
    )
    assert correction is not None
    member.observe(correction)

    for event in MemberEventFactory.departure(member, observation(key, 7), opening.id):
        member.observe(event)

    returned = observation(key, 9)
    for event in MemberEventFactory.from_observation(
        member, returned, joined=True, joined_at=returned.observed_at, roles=roles("33")
    ):
        member.observe(event)

    history.extend(member.pull_events())
    current = member.membership_id
    reassess = MemberReassessmentFactory(
        _policy=MemberReassessmentPolicy(_evidence=evidence_policy)
    ).after_loss

    def assess(
        trigger: UUID,
    ) -> (
        tuple[MemberFactTimeRevokedDomainEvent, MemberReassessmentOpenedDomainEvent]
        | ReassessmentVerdict
    ):
        return reassess(
            decisions,
            history,
            sources,
            trigger_event_id=trigger,
            decided_at=observation(key, 12).observed_at,
            expected_member_version=member.current_version,
            expected_evidence_version=stream.current_version,
            expected_review_version=review.current_version,
        )

    def retract(target: UUID, position: int) -> UUID:
        group = MemberRevisionFactory.retraction(
            history,
            target,
            replace(observation(key, position), source=Source.RECONCILIATION),
        )

        for change in group:
            member.observe(change)

        history.extend(member.pull_events())

        return group[0].id

    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id,
            key=key,
            evidence=MemberJoinEvidence(
                observation=returned, joined_at=returned.observed_at
            ),
        )
    )
    other_period = MemberEvidenceInvalidatedDomainEvent(
        aggregate_id=stream.id,
        key=key,
        observation_id=returned.observation_id,
        reason="withdrawn",
    )
    stream.observe(other_period)
    sources.extend(stream.pull_events())

    assert assess(other_period.id) is ReassessmentVerdict.UNRELATED

    with pytest.raises(ReconciliationConflictException):
        assess(correction.id)

    if whole_period:
        trigger = retract(opening.id, 10)
        assert assess(trigger) is ReassessmentVerdict.OBSOLETE
        assert assess(history[-1].id) is ReassessmentVerdict.OBSOLETE

        with pytest.raises(ReconciliationConflictException):
            assess(uuid4())

        unrelated = GuildMemberAggregate(id=member.new_stream_id())
        for event in MemberEventFactory.from_observation(
            unrelated, observation(key, 1), joined=True, roles=roles("33", "44", "55")
        ):
            unrelated.observe(event)

        with pytest.raises(ReconciliationConflictException):
            reassess(
                decisions,
                unrelated.pull_events(),
                sources,
                trigger_event_id=trigger,
                decided_at=observation(key, 12).observed_at,
                expected_member_version=unrelated.current_version,
                expected_evidence_version=stream.current_version,
                expected_review_version=review.current_version,
            )
    else:
        assert assess(retract(first.id, 10)) is ReassessmentVerdict.KEEP
        last = retract(second.id, 11)
        assert assess(other_period.id) is ReassessmentVerdict.UNRELATED
        plan = assess(last)
        assert isinstance(plan, tuple)
        revoked, opened = plan
        assert revoked.fact_id == opening.id
        assert revoked.time_event_id == correction.id
        member.observe(revoked)
        history.extend(member.pull_events())

        _reconfirm_closed_join(
            member, history, opening, stream, joined, factory, opened
        )
        with pytest.raises(ReconciliationConflictException):
            assess(opened.reference.trigger_event_id)

        sources.extend(stream.pull_events())
        assert assess(opened.reference.trigger_event_id) is ReassessmentVerdict.OBSOLETE

    restored = GuildMemberAggregate.rehydrate(history)
    assert restored.membership_id == current
    assert restored.joined_at == returned.observed_at
    assert restored.roles == roles("33")
    assert restored.last_observation == returned
    assert restored.pull_events() == []


def _reconfirm_closed_join(
    member: GuildMemberAggregate,
    history: list[DomainEvent],
    opening: GuildMemberOpeningDomainEvent,
    stream: MemberEvidenceAggregate,
    joined: MemberJoinEvidence,
    factory: MemberReconciliationEventFactory,
    opened: MemberReassessmentOpenedDomainEvent,
) -> None:
    key = opening.observation.key
    revoked = history[-1]
    assert isinstance(revoked, MemberFactTimeRevokedDomainEvent)

    linked = MemberReconciliationAggregate(id=opened.aggregate_id)
    linked.observe(opened)
    confirmation = MemberEvidenceEventFactory.presence(
        stream,
        history,
        membership_id=opening.id,
        evidence=replace(joined, observation=opening.observation),
    )
    assert confirmation is not None
    stream.observe(confirmation)
    (accepted,) = factory.reevaluate(
        linked.pull_events(),
        history,
        stream=stream,
        decided_at=observation(key, 13).observed_at,
    )
    assert isinstance(accepted, MemberReconciliationAcceptedDomainEvent)
    assert accepted.supports is not None
    (support,) = accepted.supports
    assert support.original_observation_id == joined.observation.observation_id
    assert support.observation_id == opening.observation.observation_id

    confirmed = MemberRevisionFactory.correction(
        history,
        opening.id,
        replace(
            opening.observation,
            observation_id=accepted.id,
            source=Source.RECONCILIATION,
        ),
        occurred_at=joined.joined_at,
    )
    assert confirmed is not None
    assert confirmed.revision == revoked.revision + 1
    member.observe(confirmed)
    history.extend(member.pull_events())


@pytest.mark.parametrize(
    "change", ["retraction", "same_time", "different_time", "revoked_time"]
)
def test_join_review_evaluates_changes_after_opening(
    member: GuildMemberAggregate,
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
    stream: MemberEvidenceAggregate,
    factory: MemberReconciliationEventFactory,
    change: str,
) -> None:
    key = opening.observation.key
    review = _open(key, proposal)
    assert proposal.occurred_at is not None
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id,
            key=key,
            evidence=MemberJoinEvidence(
                observation=opening.observation,
                joined_at=proposal.occurred_at,
            ),
        )
    )
    source = replace(observation(key, 8), source=Source.RECONCILIATION)

    if change == "retraction":
        for event in MemberEventFactory.departure(
            member, observation(key, 7), opening.id
        ):
            member.observe(event)

        history = member.pull_events()

        for revision in MemberRevisionFactory.retraction(history, opening.id, source):
            member.observe(revision)

        history.extend(member.pull_events())

    else:
        at = proposal.occurred_at

        if change == "different_time":
            at -= timedelta(seconds=1)

        correction = MemberRevisionFactory.correction(
            [opening], opening.id, source, occurred_at=at
        )
        assert correction is not None
        member.observe(correction)
        history = member.pull_events()

        if change == "revoked_time":
            for revoked in MemberRevisionFactory.revoke_time(
                history,
                opening.id,
                replace(observation(key, 9), source=Source.RECONCILIATION),
                time_event_id=correction.id,
            ):
                member.observe(revoked)

            history.extend(member.pull_events())

    result = factory.from_evidence(
        review,
        history,
        stream=stream,
        decided_at=source.observed_at,
        expected_review_version=review.current_version,
        expected_evidence_version=stream.current_version,
    )

    if change in {"different_time", "revoked_time"}:
        assert result is None
        assert member.joined_at != proposal.occurred_at
        return

    if change == "retraction":
        assert isinstance(result, MemberReconciliationRejectedDomainEvent)
        assert result.reason == "fact_not_active"

    else:
        assert isinstance(result, MemberReconciliationUnchangedDomainEvent)

    assert result.member_version == member.current_version
    review.observe(result)
    restored = MemberReconciliationAggregate.rehydrate(review.pull_events())
    assert restored.result == result
    assert restored.proposal == proposal


@pytest.fixture
def reopened(
    member: GuildMemberAggregate,
    opening: GuildMemberOpeningDomainEvent,
    proposal: MemberRevisionProposal,
) -> MemberReassessmentOpenedDomainEvent:
    seen = opening.observation
    reference = MemberReconciliationReference(
        decision_id=uuid7_native(),
        result_event_id=uuid7_native(),
        trigger_event_id=uuid7_native(),
    )
    assert proposal.occurred_at is not None
    correction = MemberRevisionFactory.correction(
        [opening],
        opening.id,
        replace(
            seen, observation_id=reference.result_event_id, source=Source.RECONCILIATION
        ),
        occurred_at=proposal.occurred_at,
    )
    assert correction is not None
    member.observe(correction)

    opened = MemberReassessmentOpenedDomainEvent(
        aggregate_id=MemberReconciliationAggregate.new_stream_id(),
        aggregate_version=AggregateVersion(1),
        key=seen.key,
        decision_id=uuid7_native(),
        reference=reference,
        proposal=replace(proposal, expected_version=member.current_version.bump()),
    )
    (revoked,) = MemberRevisionFactory.revoke_time(
        [opening, correction],
        opening.id,
        replace(seen, observation_id=opened.id, source=Source.RECONCILIATION),
        time_event_id=correction.id,
    )
    member.observe(revoked)

    return opened


@pytest.mark.parametrize("evidence_first", [True, False])
def test_reevaluation_waits_for_both_streams_and_closes_once(
    member: GuildMemberAggregate,
    reopened: MemberReassessmentOpenedDomainEvent,
    stream: MemberEvidenceAggregate,
    factory: MemberReconciliationEventFactory,
    evidence_first: bool,
) -> None:
    history = member.pull_events()
    proposal = reopened.proposal
    seen = observation(reopened.key, 7)
    assert proposal.occurred_at is not None
    evidence = MemberJoinTimeObservedDomainEvent(
        aggregate_id=stream.id,
        key=reopened.key,
        evidence=MemberJoinEvidence(observation=seen, joined_at=proposal.occurred_at),
    )

    def evaluate(events: list[DomainEvent]) -> list[DomainEvent]:
        return factory.reevaluate(
            events, history, stream=stream, decided_at=seen.observed_at
        )

    if evidence_first:
        stream.observe(evidence)
        assert evaluate([reopened]) == []

    for event in MemberEventFactory.role_changes(
        member, seen, proposal.fact_id, roles("33")
    ):
        member.observe(event)

    history.extend(member.pull_events())

    if not evidence_first:
        assert evaluate([reopened]) == []
        stream.observe(evidence)

    added, accepted = evaluate([reopened])
    assert isinstance(added, MemberReconciliationEvidenceAddedDomainEvent)
    assert added.evidence_id == seen.observation_id
    assert isinstance(accepted, MemberReconciliationAcceptedDomainEvent)
    assert accepted.review_version == AggregateVersion(2)
    assert accepted.member_version == member.current_version
    assert accepted.evidence_version == stream.current_version
    assert accepted.supports is not None
    (support,) = accepted.supports
    assert support.fact_ids == {history[-1].id}

    assert evaluate([reopened, added, accepted]) == []
    assert member.joined_at is None
    assert member.pull_events() == []

    stream.observe(
        MemberEvidenceInvalidatedDomainEvent(
            aggregate_id=stream.id,
            key=reopened.key,
            observation_id=seen.observation_id,
            reason="withdrawn",
        )
    )
    assert evaluate([reopened]) == []


def test_reevaluation_requires_matching_revocation_and_consistent_evidence(
    member: GuildMemberAggregate,
    reopened: MemberReassessmentOpenedDomainEvent,
    opening: GuildMemberOpeningDomainEvent,
    stream: MemberEvidenceAggregate,
    factory: MemberReconciliationEventFactory,
) -> None:
    at = reopened.proposal.occurred_at
    assert at is not None
    seen = observation(reopened.key, 8)

    for event in MemberEventFactory.role_changes(member, seen, opening.id, roles("33")):
        member.observe(event)

    history = member.pull_events()

    for item, joined_at in (
        (opening.observation, at),
        (seen, at - timedelta(seconds=1)),
    ):
        stream.observe(
            MemberJoinTimeObservedDomainEvent(
                aggregate_id=stream.id,
                key=reopened.key,
                evidence=MemberJoinEvidence(observation=item, joined_at=joined_at),
            )
        )

    assert (
        factory.reevaluate(
            [reopened], history, stream=stream, decided_at=seen.observed_at
        )
        == []
    )

    unrelated = replace(reopened, decision_id=uuid7_native())

    with pytest.raises(ReconciliationConflictException):
        factory.reevaluate(
            [unrelated], history, stream=stream, decided_at=seen.observed_at
        )

    stream.observe(
        MemberEvidenceInvalidatedDomainEvent(
            aggregate_id=stream.id,
            key=reopened.key,
            observation_id=seen.observation_id,
            reason="incorrect_time",
        )
    )
    (accepted,) = factory.reevaluate(
        [reopened], history, stream=stream, decided_at=seen.observed_at
    )
    assert isinstance(accepted, MemberReconciliationAcceptedDomainEvent)
    assert accepted.review_version == reopened.aggregate_version

    ordinary = _open(reopened.key, reopened.proposal)
    assert (
        factory.reevaluate(
            ordinary.pull_events(), history, stream=stream, decided_at=seen.observed_at
        )
        == []
    )
