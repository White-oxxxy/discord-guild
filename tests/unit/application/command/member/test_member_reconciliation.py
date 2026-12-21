from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from src.application.command.member.add_member_reconciliation_evidence.command import (
    AddMemberReconciliationEvidenceCommand,
)
from src.application.command.member.add_member_reconciliation_evidence.handler import (
    AddMemberReconciliationEvidenceCommandHandler,
)
from src.application.command.member.finish_member_reconciliation.command import (
    FinishMemberReconciliationCommand,
)
from src.application.command.member.finish_member_reconciliation.handler import (
    FinishMemberReconciliationCommandHandler,
)
from src.application.command.member.open_member_reconciliation.command import (
    OpenMemberReconciliationCommand,
)
from src.application.command.member.open_member_reconciliation.handler import (
    OpenMemberReconciliationCommandHandler,
)
from src.application.command.member.reevaluate_member_reconciliation.command import (
    ReevaluateMemberReconciliationCommand,
)
from src.application.command.member.reevaluate_member_reconciliation.handler import (
    ReevaluateMemberReconciliationCommandHandler,
)
from src.application.command.member.review.exception import (
    InvalidMemberReviewCommandException,
    MemberReviewConflictException,
)
from src.application.command.member.review.validator import MemberReviewCommandValidator
from src.application.ports.event_bus import EventBus
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.event.member import GuildMemberJoinedDomainEvent
from src.domain.event.member_reconciliation import (
    MemberReconciliationOpenedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
    MemberReconciliationUnchangedDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import OptimisticLockException
from src.domain.factories.member_reconciliation import MemberReconciliationEventFactory
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.validators.member_reconciliation import MemberReconciliationValidator
from src.domain.values.aggregate import AggregateVersion
from tests.factories.events import make_event


@pytest.fixture
def fact() -> GuildMemberJoinedDomainEvent:
    event = make_event(GuildMemberJoinedDomainEvent)
    assert isinstance(event, GuildMemberJoinedDomainEvent)
    event.aggregate_version = AggregateVersion(1)
    return event


@pytest.fixture
def command(fact: GuildMemberJoinedDomainEvent) -> OpenMemberReconciliationCommand:
    return OpenMemberReconciliationCommand(
        guild_id="11",
        user_id="22",
        fact_id=fact.id,
        expected_member_version=1,
        action="correct",
        evidence_ids=frozenset({fact.observation.observation_id}),
        occurred_at=fact.observation.observed_at,
    )


@pytest.fixture
def store() -> AsyncMock:
    result = AsyncMock(spec=EventStore)
    result.save.return_value = []
    result.save_batch.return_value = []
    return result


@pytest.fixture
def opening(store: AsyncMock) -> OpenMemberReconciliationCommandHandler:
    return OpenMemberReconciliationCommandHandler(
        _event_store=store, _validator=MemberReviewCommandValidator()
    )


@pytest.fixture
def addition(store: AsyncMock) -> AddMemberReconciliationEvidenceCommandHandler:
    return AddMemberReconciliationEvidenceCommandHandler(
        _context_validator=MemberReconciliationValidator(),
        _event_store=store,
        _validator=MemberReviewCommandValidator(),
    )


async def test_invalid_commands_fail_before_reading_streams(
    command: OpenMemberReconciliationCommand,
    opening: OpenMemberReconciliationCommandHandler,
    addition: AddMemberReconciliationEvidenceCommandHandler,
    store: AsyncMock,
) -> None:
    assert command.decision_id.version == 7
    for invalid in (
        replace(command, decision_id=uuid4()),
        replace(command, guild_id="0"),
        replace(command, user_id=" "),
        replace(command, expected_member_version=True),
        replace(command, fact_id=UUID(int=0)),
        replace(command, evidence_ids=frozenset()),
        replace(command, action="retract"),
        replace(command, occurred_at=None),
    ):
        with pytest.raises(InvalidMemberReviewCommandException):
            await opening.handle(invalid)

    add = AddMemberReconciliationEvidenceCommand(
        guild_id="11",
        user_id="22",
        decision_id=command.decision_id,
        expected_review_version=1,
        evidence_id=uuid4(),
    )

    for invalid_add in (
        replace(add, evidence_id=UUID(int=0)),
        replace(add, expected_review_version=0),
    ):
        with pytest.raises(InvalidMemberReviewCommandException):
            await addition.handle(invalid_add)

    store.find_stream.assert_not_awaited()


async def test_missing_or_unrelated_sources_do_not_create_review(
    fact: GuildMemberJoinedDomainEvent,
    command: OpenMemberReconciliationCommand,
    opening: OpenMemberReconciliationCommandHandler,
    store: AsyncMock,
) -> None:
    store.find_stream.return_value = None

    with pytest.raises(MemberReviewConflictException):
        await opening.handle(command)

    store.load_many.return_value = {fact.aggregate_id: [fact]}

    for invalid in (
        replace(command, fact_id=uuid4()),
        replace(command, expected_member_version=2),
        replace(command, evidence_ids=command.evidence_ids | {uuid4()}),
    ):
        store.find_stream.side_effect = [None, fact.aggregate_id, None]

        with pytest.raises(MemberReviewConflictException):
            await opening.handle(invalid)

    store.get_or_create_stream.assert_not_awaited()
    store.save.assert_not_awaited()
    store.save_batch.assert_not_awaited()


async def test_replays_after_completion_ignore_later_changes_to_member(
    fact: GuildMemberJoinedDomainEvent,
    command: OpenMemberReconciliationCommand,
    opening: OpenMemberReconciliationCommandHandler,
    addition: AddMemberReconciliationEvidenceCommandHandler,
    store: AsyncMock,
) -> None:
    review = MemberReconciliationAggregate(
        id=MemberReconciliationAggregate.new_stream_id()
    )
    review.observe(
        MemberReconciliationOpenedDomainEvent(
            aggregate_id=review.id,
            key=fact.observation.key,
            decision_id=command.decision_id,
            proposal=MemberReviewCommandValidator.proposal(command),
        )
    )
    review.observe(
        MemberReconciliationRejectedDomainEvent(
            aggregate_id=review.id,
            key=fact.observation.key,
            decision_id=command.decision_id,
            review_version=review.current_version,
            evidence_version=AggregateVersion(0),
            decided_at=fact.created_at,
            reason="fact_not_active",
        )
    )
    store.find_stream.return_value = review.id
    store.load.return_value = review.pull_events()
    add = AddMemberReconciliationEvidenceCommand(
        guild_id="11",
        user_id="22",
        decision_id=command.decision_id,
        expected_review_version=1,
        evidence_id=fact.observation.observation_id,
    )
    await opening.handle(command)
    await addition.handle(add)

    for changed in (
        replace(command, user_id="33"),
        replace(command, fact_id=uuid4()),
        replace(command, expected_member_version=2),
    ):
        with pytest.raises(MemberReviewConflictException):
            await opening.handle(changed)

    with pytest.raises(MemberReviewConflictException):
        await addition.handle(
            replace(add, evidence_id=uuid4(), expected_review_version=2)
        )

    store.load_many.assert_not_awaited()
    store.save.assert_not_awaited()
    store.save_batch.assert_not_awaited()


async def test_add_requires_open_review_and_current_versions(
    fact: GuildMemberJoinedDomainEvent,
    command: OpenMemberReconciliationCommand,
    addition: AddMemberReconciliationEvidenceCommandHandler,
    store: AsyncMock,
) -> None:
    add = AddMemberReconciliationEvidenceCommand(
        guild_id="11",
        user_id="22",
        decision_id=command.decision_id,
        expected_review_version=1,
        evidence_id=uuid4(),
    )
    store.find_stream.return_value = None

    with pytest.raises(MemberReviewConflictException):
        await addition.handle(add)

    review = MemberReconciliationAggregate(
        id=MemberReconciliationAggregate.new_stream_id()
    )
    review.observe(
        MemberReconciliationOpenedDomainEvent(
            aggregate_id=review.id,
            key=fact.observation.key,
            decision_id=command.decision_id,
            proposal=MemberReviewCommandValidator.proposal(command),
        )
    )
    store.load.return_value = review.pull_events()
    store.find_stream.return_value = review.id

    with pytest.raises(MemberReviewConflictException):
        await addition.handle(replace(add, expected_review_version=2))

    store.load_many.assert_not_awaited()

    for history in ([], [fact]):
        store.find_stream.side_effect = [review.id, fact.aggregate_id, None]
        store.load_many.return_value = {fact.aggregate_id: history}

        with pytest.raises(MemberReviewConflictException):
            await addition.handle(add)

    store.get_or_create_stream.assert_not_awaited()
    store.save.assert_not_awaited()
    store.save_batch.assert_not_awaited()


async def test_racing_open_does_not_overwrite_existing_decision(
    fact: GuildMemberJoinedDomainEvent,
    command: OpenMemberReconciliationCommand,
    opening: OpenMemberReconciliationCommandHandler,
    store: AsyncMock,
) -> None:
    store.find_stream.side_effect = [None, fact.aggregate_id, None]
    store.load_many.return_value = {fact.aggregate_id: [fact]}
    store.get_or_create_stream.return_value = (
        MemberReconciliationAggregate.new_stream_id()
    )
    store.save_batch.side_effect = OptimisticLockException()

    with pytest.raises(OptimisticLockException):
        await opening.handle(command)

    (append,) = store.save_batch.await_args.args[0]
    assert append.expected_version == AggregateVersion.initial()
    assert {
        key.aggregate_type: version.value
        for key, version in store.save_batch.await_args.kwargs[
            "expected_versions"
        ].items()
    } == {
        AggregateType.GUILD_MEMBER: 1,
        AggregateType.MEMBER_EVIDENCE: 0,
    }


@pytest.fixture
def bus() -> AsyncMock:
    return AsyncMock(spec=EventBus)


@pytest.fixture
def finish(
    store: AsyncMock,
    bus: AsyncMock,
    evidence_policy: MemberEvidencePolicy,
) -> FinishMemberReconciliationCommandHandler:
    return FinishMemberReconciliationCommandHandler(
        _event_store=store,
        _event_bus=bus,
        _factory=MemberReconciliationEventFactory(_policy=evidence_policy),
        _validator=MemberReviewCommandValidator(),
    )


@pytest.fixture
def decision(
    command: OpenMemberReconciliationCommand,
    fact: GuildMemberJoinedDomainEvent,
    store: AsyncMock,
) -> FinishMemberReconciliationCommand:
    review = MemberReconciliationAggregate(
        id=MemberReconciliationAggregate.new_stream_id()
    )
    review.observe(
        MemberReconciliationOpenedDomainEvent(
            aggregate_id=review.id,
            key=fact.observation.key,
            decision_id=command.decision_id,
            proposal=MemberReviewCommandValidator.proposal(command),
        )
    )
    store.find_stream.side_effect = [review.id, fact.aggregate_id, None]
    store.load.return_value = review.pull_events()
    store.load_many.return_value = {fact.aggregate_id: [fact]}

    return FinishMemberReconciliationCommand(
        guild_id="11",
        user_id="22",
        decision_id=command.decision_id,
        expected_review_version=1,
        expected_evidence_version=0,
        decided_at=fact.observation.observed_at + timedelta(seconds=1),
    )


async def test_pending_decision_keeps_review_open_without_creating_evidence(
    decision: FinishMemberReconciliationCommand,
    finish: FinishMemberReconciliationCommandHandler,
    store: AsyncMock,
    bus: AsyncMock,
) -> None:
    await finish.handle(decision)

    store.get_or_create_stream.assert_not_awaited()
    store.save.assert_not_awaited()
    store.save_batch.assert_awaited_once()
    assert store.save_batch.await_args.args[0] == []
    assert {
        key.aggregate_type: version.value
        for key, version in store.save_batch.await_args.kwargs[
            "expected_versions"
        ].items()
    } == {
        AggregateType.GUILD_MEMBER: 1,
        AggregateType.MEMBER_EVIDENCE: 0,
        AggregateType.MEMBER_RECONCILIATION: 1,
    }
    bus.publish.assert_not_awaited()


@pytest.mark.parametrize("stale", ["review", "member", "evidence"])
async def test_finish_requires_current_versions(
    stale: str,
    fact: GuildMemberJoinedDomainEvent,
    decision: FinishMemberReconciliationCommand,
    finish: FinishMemberReconciliationCommandHandler,
    store: AsyncMock,
    bus: AsyncMock,
) -> None:
    if stale == "review":
        decision = replace(decision, expected_review_version=2)
    elif stale == "member":
        store.load_many.return_value = {fact.aggregate_id: []}
    else:
        decision = replace(decision, expected_evidence_version=1)

    with pytest.raises(MemberReviewConflictException):
        await finish.handle(decision)

    store.save.assert_not_awaited()
    store.save_batch.assert_not_awaited()
    bus.publish.assert_not_awaited()


async def test_invalid_decision_never_reads_streams(
    decision: FinishMemberReconciliationCommand,
    finish: FinishMemberReconciliationCommandHandler,
    store: AsyncMock,
) -> None:
    for invalid in (
        replace(decision, expected_review_version=0),
        replace(decision, expected_evidence_version=-1),
        replace(decision, expected_evidence_version=True),
        replace(decision, decided_at=decision.decided_at.replace(tzinfo=None)),
    ):
        with pytest.raises(InvalidMemberReviewCommandException):
            await finish.handle(invalid)

    store.find_stream.assert_not_awaited()


@pytest.mark.parametrize("rejected", [True, False])
async def test_finish_without_revision_and_exact_replay(
    rejected: bool,
    fact: GuildMemberJoinedDomainEvent,
    decision: FinishMemberReconciliationCommand,
    finish: FinishMemberReconciliationCommandHandler,
    store: AsyncMock,
    bus: AsyncMock,
) -> None:
    if rejected:
        (opening,) = store.load.return_value
        store.load.return_value = [
            replace(
                opening,
                proposal=replace(opening.proposal, occurred_at=decision.decided_at),
            )
        ]
    else:
        fact.occurred_at = fact.observation.observed_at

    await finish.handle(decision)
    store.save.assert_not_awaited()
    store.save_batch.assert_awaited_once()
    (append,) = store.save_batch.await_args.args[0]
    (result,) = append.events
    member = StreamKey(
        aggregate_type=AggregateType.GUILD_MEMBER,
        guild_id=decision.guild_id,
        entity_id=decision.user_id,
    )
    assert store.save_batch.await_args.kwargs["expected_versions"] == {
        member: AggregateVersion(1),
        replace(member, aggregate_type=AggregateType.MEMBER_EVIDENCE): AggregateVersion(
            0
        ),
    }

    if rejected:
        assert isinstance(result, MemberReconciliationRejectedDomainEvent)
        assert result.reason == "invalid_time_order"
    else:
        assert isinstance(result, MemberReconciliationUnchangedDomainEvent)

    store.find_stream.side_effect = None
    store.find_stream.return_value = result.aggregate_id
    store.load.return_value = [*store.load.return_value, result]
    await finish.handle(decision)

    for changed in (
        replace(decision, expected_review_version=2),
        replace(decision, expected_evidence_version=1),
        replace(decision, decided_at=decision.decided_at + timedelta(seconds=1)),
    ):
        with pytest.raises(MemberReviewConflictException):
            await finish.handle(changed)

    store.load_many.assert_awaited_once()
    store.save_batch.assert_awaited_once()
    bus.publish.assert_not_awaited()


async def test_reevaluation_validates_command_and_guards_all_versions_on_no_change(
    decision: FinishMemberReconciliationCommand,
    store: AsyncMock,
    bus: AsyncMock,
    evidence_policy: MemberEvidencePolicy,
) -> None:
    handler = ReevaluateMemberReconciliationCommandHandler(
        _event_store=store,
        _event_bus=bus,
        _factory=MemberReconciliationEventFactory(_policy=evidence_policy),
        _validator=MemberReviewCommandValidator(),
    )
    command = ReevaluateMemberReconciliationCommand(
        guild_id=decision.guild_id,
        user_id=decision.user_id,
        decision_id=decision.decision_id,
        decided_at=decision.decided_at,
    )

    for invalid in (
        replace(command, decision_id=uuid4()),
        replace(command, decided_at=command.decided_at.replace(tzinfo=None)),
        replace(command, user_id="0"),
    ):
        with pytest.raises(InvalidMemberReviewCommandException):
            await handler.handle(invalid)

    store.find_stream.assert_not_awaited()
    store.save_batch.side_effect = OptimisticLockException()

    with pytest.raises(OptimisticLockException):
        await handler.handle(command)

    store.save_batch.assert_awaited_once()
    assert store.save_batch.await_args.args[0] == []
    assert {
        key.aggregate_type: version.value
        for key, version in store.save_batch.await_args.kwargs[
            "expected_versions"
        ].items()
    } == {
        AggregateType.GUILD_MEMBER: 1,
        AggregateType.MEMBER_EVIDENCE: 0,
        AggregateType.MEMBER_RECONCILIATION: 1,
    }
    bus.publish.assert_not_awaited()
