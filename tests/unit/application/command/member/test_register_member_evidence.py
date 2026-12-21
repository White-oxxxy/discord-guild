from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    InvalidObservationException,
    ObservationIdentityConflictException,
)
from src.application.command.member.register_member_evidence.handler import (
    RegisterMemberEvidenceHandler,
)
from src.application.command.member.validator import MemberCommandValidator
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import Source


@pytest.fixture
def command() -> ObserveGuildMemberCommand:
    return ObserveGuildMemberCommand(
        guild_id="11",
        user_id="22",
        observation_id=uuid4(),
        source="gateway",
        source_key="session:42",
        stream_position=42,
        delivery="live",
        action="update",
        joined_at=datetime(2026, 12, 1, tzinfo=UTC),
        observed_at=datetime(2026, 12, 2, tzinfo=UTC),
    )


@pytest.fixture
def store() -> AsyncMock:
    store = AsyncMock(spec=EventStore)
    store.get_or_create_stream.return_value = MemberEvidenceAggregate.new_stream_id()
    store.load.return_value = []
    store.save.return_value = []

    return store


@pytest.fixture
def handler(store: AsyncMock) -> RegisterMemberEvidenceHandler:
    return RegisterMemberEvidenceHandler(
        _event_store=store,
        _observations=MemberObservationFactory(),
        _validator=MemberCommandValidator(),
    )


async def test_register_without_membership(
    handler: RegisterMemberEvidenceHandler,
    store: AsyncMock,
    command: ObserveGuildMemberCommand,
) -> None:
    await handler.handle(replace(command, action="add"))

    store.get_or_create_stream.assert_awaited_once_with(
        StreamKey(
            aggregate_type=AggregateType.MEMBER_EVIDENCE, guild_id="11", entity_id="22"
        )
    )
    stream = store.get_or_create_stream.return_value
    store.load.assert_awaited_once_with(stream)
    (event,) = store.save.await_args.args[0]

    assert isinstance(event, MemberJoinTimeObservedDomainEvent)
    assert event.aggregate_id == stream
    assert event.evidence.joined_at == command.joined_at
    assert event.evidence.observation == MemberObservationFactory().from_command(
        command
    )
    store.save.assert_awaited_once_with(
        [event],
        expected_version=AggregateVersion(0),
        observation_id=command.observation_id,
    )


async def test_skip_absence_and_missing_time_after_validation(
    handler: RegisterMemberEvidenceHandler,
    store: AsyncMock,
    command: ObserveGuildMemberCommand,
) -> None:
    await handler.handle(replace(command, action="remove"))
    await handler.handle(replace(command, joined_at=None))

    for invalid in (
        replace(command, source_key=" ", joined_at=None),
        replace(command, joined_at=command.observed_at + timedelta(seconds=1)),
        replace(command, action="snapshot"),
        replace(command, source="audit"),
    ):
        with pytest.raises(InvalidObservationException):
            await handler.handle(invalid)

    assert not store.mock_calls


async def test_compare_repeats_before_saving_independent_snapshot(
    handler: RegisterMemberEvidenceHandler,
    store: AsyncMock,
    command: ObserveGuildMemberCommand,
) -> None:
    await handler.handle(command)
    store.load.return_value = store.save.await_args.args[0]
    store.save.reset_mock()

    await handler.handle(command)
    later = replace(
        command, observation_id=uuid4(), stream_position=43, source_key="session:43"
    )
    await handler.handle(later)

    with pytest.raises(ObservationIdentityConflictException):
        await handler.handle(replace(command, joined_at=command.observed_at))

    store.save.assert_not_awaited()
    store.has_observation.assert_not_awaited()

    snapshot = replace(
        later,
        action="snapshot",
        source="reconciliation",
        sync_id=uuid4(),
        source_key="snapshot:43",
    )
    await handler.handle(snapshot)
    (event,) = store.save.await_args.args[0]

    assert event.evidence.observation.source is Source.RECONCILIATION
    assert event.aggregate_version == AggregateVersion(2)
    store.save.assert_awaited_once_with(
        [event],
        expected_version=AggregateVersion(1),
        observation_id=snapshot.observation_id,
    )


async def test_invalidation_blocks_original_but_allows_new_observation(
    handler: RegisterMemberEvidenceHandler,
    store: AsyncMock,
    command: ObserveGuildMemberCommand,
) -> None:
    await handler.handle(command)
    history = store.save.await_args.args[0]
    stream = MemberEvidenceAggregate.rehydrate(history)
    assert stream.key is not None

    stream.observe(
        MemberEvidenceInvalidatedDomainEvent(
            aggregate_id=stream.id,
            key=stream.key,
            observation_id=command.observation_id,
            reason="incorrect_source",
        )
    )
    store.load.return_value = history + stream.pull_events()
    store.save.reset_mock()

    await handler.handle(command)
    store.save.assert_not_awaited()

    fresh = replace(
        command, observation_id=uuid4(), stream_position=44, source_key="session:44"
    )
    await handler.handle(fresh)

    (event,) = store.save.await_args.args[0]
    store.save.assert_awaited_once_with(
        [event],
        expected_version=AggregateVersion(2),
        observation_id=fresh.observation_id,
    )


async def test_reject_stream_for_another_member_or_aggregate(
    handler: RegisterMemberEvidenceHandler,
    store: AsyncMock,
    command: ObserveGuildMemberCommand,
) -> None:
    await handler.handle(command)
    store.load.return_value = store.save.await_args.args[0]
    store.save.reset_mock()

    with pytest.raises(CorruptedStreamException):
        await handler.handle(replace(command, user_id="33"))

    store.get_or_create_stream.return_value = MemberEvidenceAggregate.new_stream_id()

    with pytest.raises(CorruptedStreamException):
        await handler.handle(command)

    store.save.assert_not_awaited()
