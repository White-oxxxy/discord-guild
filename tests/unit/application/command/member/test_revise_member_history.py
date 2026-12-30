from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from src.application.command.member.late import LateMemberResolver
from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    ObservationIdentityConflictException,
)
from src.application.command.member.revise_member_history.command import (
    ReviseMemberHistoryCommand,
)
from src.application.command.member.revise_member_history.exception import (
    InvalidRevisionCommandException,
    RevisionConflictException,
)
from src.application.command.member.revise_member_history.handler import (
    ReviseMemberHistoryCommandHandler,
)
from src.application.command.member.revise_member_history.validator import (
    MemberRevisionCommandValidator,
)
from src.application.command.member.validator import MemberCommandValidator
from src.application.ports.event_bus import EventBus
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberFactDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleEndingTimeConfirmedDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event_store.base import (
    MEMBER_HISTORY,
    AggregateType,
    EventStore,
    SequenceEntry,
)
from src.domain.event_store.exception import (
    CorruptedStreamException,
    OptimisticLockException,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.member_evidence import MemberEvidenceEventFactory
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.uuid7 import uuid7_native
from src.domain.validators.member import MemberHistoryValidator
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import MemberJoinEvidence
from tests.factories.history import observation, roles


@pytest.fixture
def history(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> list[DomainEvent]:
    return _closed_period(member, member_key, "33")


def _closed_period(
    member: GuildMemberAggregate, member_key: MemberKey, *role_ids: str
) -> list[DomainEvent]:
    for event in MemberEventFactory.from_observation(
        member, observation(member_key, 5), joined=False, roles=roles(*role_ids)
    ):
        member.observe(event)

    assert member.membership_id is not None

    for event in MemberEventFactory.departure(
        member, observation(member_key, 8), member.membership_id
    ):
        member.observe(event)

    return member.pull_events()


@pytest.fixture
def command(
    history: list[DomainEvent], member_key: MemberKey
) -> ReviseMemberHistoryCommand:
    return ReviseMemberHistoryCommand(
        guild_id="11",
        user_id="22",
        observation_id=uuid4(),
        observed_at=observation(member_key, 10).observed_at,
        source="reconciliation",
        source_key="review:1",
        stream_position=10,
        delivery="import",
        fact_id=history[0].id,
        expected_version=4,
        action="correct",
        occurred_at=observation(member_key, 2).observed_at,
    )


def _entries(events: list[DomainEvent], start: int) -> list[SequenceEntry]:
    return [
        SequenceEntry(
            id=uuid7_native(),
            sequence_name=MEMBER_HISTORY,
            sequence_key="11",
            position=position,
            recorded_at=event.created_at,
            event=event,
        )
        for position, event in enumerate(events, start)
    ]


@pytest.fixture
def store(history: list[DomainEvent]) -> AsyncMock:
    result = AsyncMock(spec=EventStore)
    result.find_stream.side_effect = lambda key: (
        history[0].aggregate_id
        if key.aggregate_type == AggregateType.GUILD_MEMBER
        else None
    )
    result.load.side_effect = lambda stream: list(history)

    def save(
        events: list[DomainEvent],
        *,
        expected_version: AggregateVersion,
        observation_id: UUID,
    ) -> list[SequenceEntry]:
        assert expected_version == history[-1].aggregate_version
        history.extend(events)
        MemberHistoryValidator.validate_references(
            history, stored_version=expected_version.value
        )

        return _entries(events, 46 + expected_version.value)

    result.save.side_effect = save

    return result


@pytest.fixture
def bus() -> AsyncMock:
    return AsyncMock(spec=EventBus)


@pytest.fixture
def handler(store: AsyncMock, bus: AsyncMock) -> ReviseMemberHistoryCommandHandler:
    return ReviseMemberHistoryCommandHandler(
        _observations=MemberObservationFactory(),
        _validator=MemberRevisionCommandValidator(),
        _event_store=store,
        _event_bus=bus,
    )


@pytest.mark.parametrize("index", [0, 1])
async def test_correction_then_retraction_preserves_evidence(
    command: ReviseMemberHistoryCommand,
    history: list[DomainEvent],
    store: AsyncMock,
    index: int,
    handler: ReviseMemberHistoryCommandHandler,
    bus: AsyncMock,
) -> None:
    origin = history[index]
    assert isinstance(origin, GuildMemberFactDomainEvent)
    command = replace(command, fact_id=origin.id)
    await handler.handle(command)
    await handler.handle(command)

    bus.publish.assert_awaited_once()
    store.save.assert_awaited_once()
    assert store.save.await_args.kwargs["observation_id"] == command.observation_id
    (correction,) = bus.publish.await_args.args[0]
    assert correction.action == ("joined" if index == 0 else "assigned")
    assert correction.fact_id == origin.id
    assert correction.stream_position == 50
    assert correction.revision == 2
    assert correction.supporting_observation_ids == (command.observation_id,)
    assert correction.occurred_at == command.occurred_at
    assert correction.observation_id == origin.observation.observation_id
    assert correction.observed_at == origin.observation.observed_at
    assert correction.source == origin.observation.source
    assert correction.delivery == origin.observation.delivery
    assert not correction.retracted

    with pytest.raises(RevisionConflictException):
        await handler.handle(replace(command, occurred_at=command.observed_at))

    withdrawal = replace(
        command,
        observation_id=uuid4(),
        source_key="review:2",
        stream_position=11,
        action="retract",
        expected_version=5,
        occurred_at=None,
    )
    await handler.handle(withdrawal)
    await handler.handle(withdrawal)
    await handler.handle(command)

    assert store.save.await_count == bus.publish.await_count == 2
    group = bus.publish.await_args.args[0]
    expected = history[:4] if index == 0 else history[1:3]
    assert [row.fact_id for row in group] == [event.id for event in expected]
    assert [row.stream_position for row in group] == list(range(51, 51 + len(group)))
    assert all(row.retracted for row in group)
    assert group[0].action == correction.action
    assert group[0].occurred_at == correction.occurred_at
    assert group[0].revision == 3
    assert group[0].supporting_observation_ids == (
        command.observation_id,
        withdrawal.observation_id,
    )
    assert all(row.revision == 2 for row in group[1:])

    late = ObserveGuildMemberCommand(
        guild_id="11",
        user_id="22",
        action="update",
        observation_id=uuid4(),
        stream_position=6,
        observed_at=command.observed_at,
        delivery="resume",
        source="gateway",
        source_key="session:6",
        role_ids=("33",),
    )
    with pytest.raises(ObservationIdentityConflictException):
        await LateMemberResolver(
            _validator=MemberCommandValidator(),
            _event_store=store,
            _positions=AsyncMock(),
        ).resolve(late, history)


async def test_departure_correction_saves_and_publishes_one_group(
    command: ReviseMemberHistoryCommand,
    history: list[DomainEvent],
    store: AsyncMock,
    handler: ReviseMemberHistoryCommandHandler,
    bus: AsyncMock,
) -> None:
    ended, left = history[-2:]
    exact = command.observed_at - timedelta(seconds=3)
    departure = replace(command, fact_id=left.id, occurred_at=exact)

    with pytest.raises(RevisionConflictException):
        await handler.handle(replace(departure, fact_id=ended.id))

    store.save.assert_not_awaited()
    bus.publish.assert_not_awaited()

    await handler.handle(departure)
    await handler.handle(departure)
    await handler.handle(replace(departure, observation_id=uuid4(), expected_version=6))

    with pytest.raises(RevisionConflictException):
        await handler.handle(replace(departure, action="complete_role_endings"))

    store.save.assert_awaited_once()
    bus.publish.assert_awaited_once()
    assert store.save.await_args.kwargs["observation_id"] == command.observation_id
    assert [event.aggregate_version.value for event in history[4:]] == [5, 6]

    group = bus.publish.await_args.args[0]
    assert [row.fact_id for row in group] == [left.id, ended.id]
    assert [row.action for row in group] == ["left", "membership_ended"]
    assert [row.stream_position for row in group] == [50, 51]
    assert all(row.occurred_at == exact and row.revision == 2 for row in group)
    assert all(
        row.supporting_observation_ids == (command.observation_id,) for row in group
    )

    later = replace(
        departure,
        observation_id=uuid4(),
        expected_version=6,
        occurred_at=exact - timedelta(seconds=1),
    )
    await handler.handle(later)
    await handler.handle(departure)

    assert store.save.await_count == bus.publish.await_count == 2
    updated = bus.publish.await_args.args[0]
    assert [row.stream_position for row in updated] == [52, 53]
    assert all(
        row.occurred_at == later.occurred_at and row.revision == 3 for row in updated
    )
    assert all(
        row.supporting_observation_ids == (command.observation_id, later.observation_id)
        for row in updated
    )


async def test_late_update_uses_corrected_join(
    command: ReviseMemberHistoryCommand,
    history: list[DomainEvent],
    store: AsyncMock,
    handler: ReviseMemberHistoryCommandHandler,
) -> None:
    await handler.handle(command)
    late = ObserveGuildMemberCommand(
        guild_id="11",
        user_id="22",
        action="update",
        observation_id=uuid4(),
        stream_position=6,
        observed_at=command.observed_at,
        delivery="resume",
        source="gateway",
        source_key="session:6",
        joined_at=command.occurred_at,
    )

    resolver = LateMemberResolver(
        _validator=MemberCommandValidator(), _event_store=store, _positions=AsyncMock()
    )
    assert await resolver.resolve(late, history) is None

    with pytest.raises(ObservationIdentityConflictException):
        await resolver.resolve(replace(late, joined_at=command.observed_at), history)


async def test_invalid_revision_never_loads_stream(
    command: ReviseMemberHistoryCommand,
    store: AsyncMock,
    handler: ReviseMemberHistoryCommandHandler,
) -> None:
    for invalid in (
        replace(command, fact_id=UUID(int=0)),
        replace(command, source="audit"),
        replace(command, source="gateway"),
        replace(command, expected_version=True),
        replace(command, action="retract"),
        replace(command, occurred_at=None),
        replace(command, action="complete_role_endings", occurred_at=None),
        replace(
            command,
            action="complete_role_endings",
            occurred_at=command.observed_at.replace(tzinfo=None),
        ),
        replace(command, occurred_at=command.observed_at + timedelta(seconds=1)),
    ):
        with pytest.raises(InvalidRevisionCommandException):
            await handler.handle(invalid)

    store.find_stream.assert_not_awaited()


async def test_conflict_never_creates_stream_or_publishes(
    command: ReviseMemberHistoryCommand,
    store: AsyncMock,
    handler: ReviseMemberHistoryCommandHandler,
    bus: AsyncMock,
) -> None:
    for conflict in (
        replace(command, fact_id=uuid4()),
        replace(command, expected_version=3),
        replace(command, occurred_at=command.observed_at),
    ):
        with pytest.raises(RevisionConflictException):
            await handler.handle(conflict)

    store.find_stream.side_effect = None
    store.find_stream.return_value = None
    with pytest.raises(RevisionConflictException):
        await handler.handle(command)

    store.get_or_create_stream.assert_not_awaited()
    store.save.assert_not_awaited()
    store.save_batch.assert_not_awaited()
    bus.publish.assert_not_awaited()


async def test_incomplete_sequence_must_abort(
    command: ReviseMemberHistoryCommand,
    store: AsyncMock,
    handler: ReviseMemberHistoryCommandHandler,
    bus: AsyncMock,
) -> None:
    store.save.side_effect = None
    store.save.return_value = []

    with pytest.raises(CorruptedStreamException):
        await handler.handle(command)

    bus.publish.assert_not_awaited()


async def test_missing_role_position_prevents_departure_publication(
    command: ReviseMemberHistoryCommand,
    history: list[DomainEvent],
    store: AsyncMock,
    handler: ReviseMemberHistoryCommandHandler,
    bus: AsyncMock,
) -> None:
    departure = replace(
        command,
        fact_id=history[-1].id,
        occurred_at=command.observed_at - timedelta(seconds=3),
    )

    def save(events: list[DomainEvent], **kwargs: object) -> list[SequenceEntry]:
        assert len(events) == 2

        return _entries(events[:1], 50)

    store.save.side_effect = save

    with pytest.raises(CorruptedStreamException):
        await handler.handle(departure)

    bus.publish.assert_not_awaited()


async def test_late_update_after_withdrawn_assignment_can_confirm_newer_roles(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    for position, observed in (
        (1, roles()),
        (3, roles("33")),
        (5, roles()),
        (7, roles("33")),
    ):
        for event in MemberEventFactory.from_observation(
            member,
            observation(member_key, position),
            joined=position == 1,
            roles=observed,
        ):
            member.observe(event)

    original = member.pull_events()
    evidence = observation(member_key, 20)

    for revision in MemberRevisionFactory.retraction(
        original, original[2].id, evidence
    ):
        member.observe(revision)

    revised = [*original, *member.pull_events()]

    for event in MemberEventFactory.role_changes(
        member, observation(member_key, 9), original[0].id, roles("44")
    ):
        member.observe(event)

    revised.extend(member.pull_events())
    late = ObserveGuildMemberCommand(
        guild_id="11",
        user_id="22",
        action="update",
        observation_id=uuid4(),
        stream_position=10,
        observed_at=observation(member_key, 10).observed_at,
        delivery="resume",
        source="gateway",
        source_key="session:10",
        role_ids=("44",),
    )
    assert (
        await LateMemberResolver(
            _validator=MemberCommandValidator(),
            _event_store=AsyncMock(),
            _positions=AsyncMock(),
        ).resolve(late, revised)
        is None
    )


async def test_late_add_uses_corrected_previous_departure(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    opening = MemberEventFactory.opening(
        member.id, observation(member_key, 1), joined=True, joined_at=None
    )
    member.observe(opening)

    for event in MemberEventFactory.departure(
        member, observation(member_key, 6), opening.id
    ):
        member.observe(event)

    original = member.pull_events()
    correction = MemberRevisionFactory.correction(
        original,
        original[-1].id,
        observation(member_key, 20),
        occurred_at=observation(member_key, 3).observed_at,
    )
    assert correction is not None
    member.observe(correction)
    discovery = MemberEventFactory.opening(
        member.id, observation(member_key, 8), joined=False, joined_at=None
    )
    member.observe(discovery)
    revised = [*original, *member.pull_events()]

    late = ObserveGuildMemberCommand(
        guild_id="11",
        user_id="22",
        action="add",
        observation_id=uuid4(),
        stream_position=7,
        observed_at=observation(member_key, 7).observed_at,
        delivery="resume",
        source="gateway",
        source_key="session:7",
        joined_at=observation(member_key, 5).observed_at,
    )
    positions = AsyncMock()
    positions.clear_member_interval.return_value = True
    resolver = LateMemberResolver(
        _validator=MemberCommandValidator(),
        _event_store=AsyncMock(),
        _positions=positions,
    )
    historical = await resolver.resolve(late, revised)
    assert historical is not None
    assert historical.membership_id == discovery.id

    with pytest.raises(ObservationIdentityConflictException):
        await resolver.resolve(
            replace(late, joined_at=correction.occurred_at),
            revised,
        )


@pytest.mark.parametrize("known", [0, 1])
async def test_complete_only_missing_role_endings_for_confirmed_departure(
    command: ReviseMemberHistoryCommand,
    history: list[DomainEvent],
    member_key: MemberKey,
    store: AsyncMock,
    known: int,
    handler: ReviseMemberHistoryCommandHandler,
    bus: AsyncMock,
) -> None:
    member = GuildMemberAggregate(id=history[0].aggregate_id)
    history[:] = _closed_period(member, member_key, "33", "44")
    first, second, left = history[-3:]
    assert isinstance(left, GuildMemberFactDomainEvent)
    exact = observation(member_key, 7).observed_at

    for position, target in enumerate([left, first][: 1 + known], 9):
        member.observe(
            MemberFactTimeConfirmedDomainEvent(
                aggregate_id=member.id,
                membership_id=left.membership_id,
                fact_id=target.id,
                observation=observation(member_key, position),
                occurred_at=exact,
                revision=2,
            )
        )

    history.extend(member.pull_events())
    decision = replace(
        command,
        action="complete_role_endings",
        fact_id=left.id,
        expected_version=len(history),
        occurred_at=exact,
        stream_position=12,
        observed_at=observation(member_key, 12).observed_at,
    )

    await handler.handle(replace(decision, action="correct", observation_id=uuid4()))

    with pytest.raises(RevisionConflictException):
        await handler.handle(
            replace(decision, occurred_at=exact - timedelta(seconds=1))
        )

    store.save.assert_not_awaited()
    bus.publish.assert_not_awaited()

    await handler.handle(decision)
    await handler.handle(decision)
    await handler.handle(
        replace(decision, observation_id=uuid4(), expected_version=len(history))
    )

    store.save.assert_awaited_once()
    bus.publish.assert_awaited_once()
    expected = [first.id, second.id][known:]
    group = bus.publish.await_args.args[0]
    assert [row.fact_id for row in group] == expected

    for row in group:
        assert row.action == "membership_ended"
        assert row.revision == 2
        assert row.occurred_at == exact
        assert row.observation_id == left.observation.observation_id
        assert row.supporting_observation_ids == (decision.observation_id,)
        assert (
            row.correction_reason == MemberRoleEndingTimeConfirmedDomainEvent.event_name
        )

    for conflict in (
        replace(decision, fact_id=expected[0]),
        replace(decision, action="correct", fact_id=expected[0]),
        replace(decision, stream_position=13),
        replace(decision, expected_version=len(history)),
        replace(decision, occurred_at=exact - timedelta(seconds=1)),
    ):
        with pytest.raises(RevisionConflictException):
            await handler.handle(conflict)

    await handler.handle(
        replace(
            decision,
            action="correct",
            observation_id=uuid4(),
            expected_version=len(history),
            occurred_at=exact - timedelta(seconds=1),
        )
    )
    await handler.handle(decision)

    assert store.save.await_count == bus.publish.await_count == 2


async def test_conflicting_withdrawal_does_not_publish_or_save_separately(
    command: ReviseMemberHistoryCommand,
    history: list[DomainEvent],
    member_key: MemberKey,
    store: AsyncMock,
    handler: ReviseMemberHistoryCommandHandler,
    bus: AsyncMock,
) -> None:
    opening = history[0]
    assert isinstance(opening, GuildMemberFactDomainEvent)
    stream = MemberEvidenceAggregate(id=MemberEvidenceAggregate.new_stream_id())
    original = MemberJoinEvidence(
        observation=observation(member_key, 6),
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
        evidence=replace(original, observation=opening.observation),
    )
    assert confirmation is not None
    stream.observe(confirmation)

    store.find_stream.side_effect = [opening.aggregate_id, stream.id]
    store.load.side_effect = [history, stream.pull_events()]
    store.save_batch.side_effect = OptimisticLockException()

    with pytest.raises(OptimisticLockException):
        await handler.handle(replace(command, action="retract", occurred_at=None))

    store.save.assert_not_awaited()
    bus.publish.assert_not_awaited()
    store.save_batch.assert_awaited_once()
    member_batch, evidence_batch = store.save_batch.await_args.args[0]
    assert member_batch.expected_version == history[-1].aggregate_version
    assert evidence_batch.expected_version == stream.current_version
    assert (
        store.save_batch.await_args.kwargs["observation_id"] == command.observation_id
    )
    (withdrawal,) = evidence_batch.events
    assert isinstance(withdrawal, MemberEvidenceInvalidatedDomainEvent)
    assert withdrawal.observation_id == opening.observation.observation_id
