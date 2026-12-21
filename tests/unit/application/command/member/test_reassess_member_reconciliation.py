from dataclasses import replace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.application.command.member.reassess_member_reconciliation.handler import (
    ReassessMemberReconciliationCommandHandler,
)
from src.application.command.member.review.exception import (
    InvalidMemberReviewCommandException,
    ManualMemberReviewRequiredException,
    MemberReviewConflictException,
)
from src.application.command.member.review.validator import MemberReviewCommandValidator
from src.application.ports.event_bus import EventBus
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.event.member import MemberFactTimeRevokedDomainEvent
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
)
from src.domain.event_store.base import (
    MEMBER_HISTORY,
    AggregateType,
    EventStore,
    SequenceEntry,
    StreamAppend,
    StreamKey,
)
from src.domain.event_store.exception import (
    CorruptedStreamException,
    OptimisticLockException,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.member_reassessment import MemberReassessmentFactory
from src.domain.factories.member_reconciliation import MemberReconciliationEventFactory
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.policies.member_reassessment import MemberReassessmentPolicy
from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey, Source
from src.domain.values.member.reconciliation import (
    MemberJoinEvidence,
    MemberRevisionProposal,
    RevisionAction,
)
from tests.factories.history import observation


@pytest.fixture
def store() -> AsyncMock:
    return AsyncMock(spec=EventStore)


@pytest.fixture
def bus() -> AsyncMock:
    return AsyncMock(spec=EventBus)


@pytest.fixture
def handler(
    store: AsyncMock, bus: AsyncMock, evidence_policy: MemberEvidencePolicy
) -> ReassessMemberReconciliationCommandHandler:
    return ReassessMemberReconciliationCommandHandler(
        _validator=MemberReviewCommandValidator(),
        _factory=MemberReassessmentFactory(
            _policy=MemberReassessmentPolicy(_evidence=evidence_policy)
        ),
        _links=AsyncMock(),
        _event_store=store,
        _event_bus=bus,
    )


@pytest.fixture
def command(
    member: GuildMemberAggregate,
    member_key: MemberKey,
    store: AsyncMock,
    evidence_policy: MemberEvidencePolicy,
) -> ReassessMemberReconciliationCommand:
    seen = observation(member_key, 5)
    exact = observation(member_key, 2).observed_at
    opening = MemberEventFactory.opening(member.id, seen, joined=False, joined_at=None)
    member.observe(opening)

    evidence = MemberEvidenceAggregate(id=MemberEvidenceAggregate.new_stream_id())
    evidence.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=evidence.id,
            key=member_key,
            evidence=MemberJoinEvidence(observation=seen, joined_at=exact),
        )
    )
    review = MemberReconciliationAggregate(
        id=MemberReconciliationAggregate.new_stream_id()
    )
    review.observe(
        MemberReconciliationOpenedDomainEvent(
            aggregate_id=review.id,
            key=member_key,
            decision_id=uuid7_native(),
            proposal=MemberRevisionProposal(
                action=RevisionAction.CORRECT,
                fact_id=opening.id,
                occurred_at=exact,
                expected_version=member.current_version,
                evidence_ids=frozenset({seen.observation_id}),
            ),
        )
    )
    result = MemberReconciliationEventFactory(_policy=evidence_policy).from_evidence(
        review,
        [opening],
        stream=evidence,
        decided_at=seen.observed_at,
        expected_review_version=review.current_version,
        expected_evidence_version=evidence.current_version,
    )
    assert isinstance(result, MemberReconciliationAcceptedDomainEvent)
    review.observe(result)

    correction = MemberRevisionFactory.correction(
        [opening],
        opening.id,
        replace(seen, observation_id=result.id, source=Source.RECONCILIATION),
        occurred_at=exact,
    )
    assert correction is not None
    member.observe(correction)
    trigger = MemberEvidenceInvalidatedDomainEvent(
        aggregate_id=evidence.id,
        key=member_key,
        observation_id=seen.observation_id,
        reason="withdrawn",
    )
    evidence.observe(trigger)

    streams = {
        AggregateType.GUILD_MEMBER: member.id,
        AggregateType.MEMBER_RECONCILIATION: review.id,
        AggregateType.MEMBER_EVIDENCE: evidence.id,
    }
    store.find_stream.side_effect = lambda key: streams[key.aggregate_type]
    store.load_many.return_value = {
        aggregate.id: aggregate.pull_events()
        for aggregate in (review, member, evidence)
    }
    store.get_or_create_stream.return_value = (
        MemberReconciliationAggregate.new_stream_id()
    )
    return ReassessMemberReconciliationCommand(
        guild_id="11",
        user_id="22",
        decision_id=result.decision_id,
        result_event_id=result.id,
        trigger_event_id=trigger.id,
        decided_at=observation(member_key, 8).observed_at,
    )


async def test_reassessment_saves_both_streams_and_publishes_only_time_revocation(
    handler: ReassessMemberReconciliationCommandHandler,
    command: ReassessMemberReconciliationCommand,
    store: AsyncMock,
    bus: AsyncMock,
    member: GuildMemberAggregate,
) -> None:
    history = store.load_many.return_value[member.id]
    opening, applied = history

    def save(streams: list[StreamAppend], **kwargs: object) -> list[SequenceEntry]:
        return [
            SequenceEntry(
                id=uuid7_native(),
                sequence_name=MEMBER_HISTORY,
                sequence_key="11",
                position=8,
                recorded_at=command.decided_at,
                event=streams[0].events[0],
            )
        ]

    store.save_batch.side_effect = save
    await handler.handle(command)
    args = store.save_batch.await_args
    assert args is not None
    revision, linked = args.args[0]
    assert revision.expected_version == AggregateVersion(2)
    assert linked.expected_version == AggregateVersion(0)
    (revoked,) = revision.events
    (opened,) = linked.events
    assert isinstance(revoked, MemberFactTimeRevokedDomainEvent)
    assert isinstance(opened, MemberReassessmentOpenedDomainEvent)
    assert opened.aggregate_id == store.get_or_create_stream.return_value
    store.get_or_create_stream.assert_awaited_once_with(
        StreamKey(
            aggregate_type=AggregateType.MEMBER_RECONCILIATION,
            guild_id="11",
            entity_id=str(opened.decision_id),
        )
    )
    assert opened.reference.result_event_id == command.result_event_id
    assert opened.reference.trigger_event_id == command.trigger_event_id
    assert (
        args.kwargs["observation_id"] == opened.id == revoked.observation.observation_id
    )
    assert args.kwargs["expected_versions"] == {
        StreamKey(
            aggregate_type=AggregateType.MEMBER_RECONCILIATION,
            guild_id="11",
            entity_id=str(command.decision_id),
        ): AggregateVersion(2),
        StreamKey(
            aggregate_type=AggregateType.MEMBER_EVIDENCE, guild_id="11", entity_id="22"
        ): AggregateVersion(2),
    }
    assert revoked.time_event_id == applied.id
    assert opened.proposal.expected_version == revoked.aggregate_version

    (published,) = bus.publish.await_args.args[0]
    assert published.fact_id == opening.id
    assert published.revision == 3
    assert published.action == "discovered"
    assert published.observed_at == opening.observation.observed_at
    assert published.occurred_at is None
    assert not published.retracted

    history.append(revoked)
    store.load.return_value = [opened]
    handler._links = AsyncMock()
    handler._links.find_opening.return_value = opened.aggregate_id
    store.save_batch.side_effect = None
    await handler.handle(command)
    store.get_or_create_stream.assert_awaited_once()
    assert store.save_batch.await_count == 2
    assert store.save_batch.await_args.args[0] == []
    bus.publish.assert_awaited_once()


async def test_conflicts_and_manual_review_do_not_create_streams(
    handler: ReassessMemberReconciliationCommandHandler,
    command: ReassessMemberReconciliationCommand,
    store: AsyncMock,
    bus: AsyncMock,
) -> None:
    with pytest.raises(InvalidMemberReviewCommandException):
        await handler.handle(replace(command, trigger_event_id=uuid4()))
    store.find_stream.assert_not_awaited()

    for invalid in (
        replace(command, user_id="33"),
        replace(command, result_event_id=uuid7_native()),
        replace(command, trigger_event_id=uuid7_native()),
    ):
        with pytest.raises(MemberReviewConflictException):
            await handler.handle(invalid)

    review = next(iter(store.load_many.return_value.values()))
    review[-1].supports = None
    with pytest.raises(ManualMemberReviewRequiredException):
        await handler.handle(command)

    store.get_or_create_stream.assert_not_awaited()
    store.save_batch.assert_awaited_once()
    assert store.save_batch.await_args.args[0] == []
    bus.publish.assert_not_awaited()


@pytest.mark.parametrize("conflict", [True, False])
async def test_reassessment_requires_successful_batch_and_journal_position(
    handler: ReassessMemberReconciliationCommandHandler,
    command: ReassessMemberReconciliationCommand,
    store: AsyncMock,
    bus: AsyncMock,
    conflict: bool,
) -> None:
    if conflict:
        store.save_batch.side_effect = OptimisticLockException()
    else:
        store.save_batch.return_value = []

    with pytest.raises(
        OptimisticLockException if conflict else CorruptedStreamException
    ):
        await handler.handle(command)

    bus.publish.assert_not_awaited()
