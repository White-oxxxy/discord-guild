from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest

from src.application.command.member.confirm_member_presence.handler import (
    ConfirmMemberPresenceHandler,
)
from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    InvalidObservationException,
)
from src.application.command.member.validator import MemberCommandValidator
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.event.member_evidence import (
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.event_store.base import EventStore
from src.domain.factories.member import MemberEventFactory
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import MemberJoinEvidence
from tests.factories.history import observation


@pytest.fixture
def command(member_key: MemberKey) -> ObserveGuildMemberCommand:
    observed = observation(member_key, 4)

    return ObserveGuildMemberCommand(
        guild_id=member_key.guild_id.value,
        user_id=member_key.user_id.value,
        observation_id=observed.observation_id,
        source="gateway",
        source_key="session:4",
        stream_position=observed.position,
        delivery="live",
        action="add",
        joined_at=observed.observed_at - timedelta(days=1),
        observed_at=observed.observed_at,
    )


@pytest.fixture
def store() -> AsyncMock:
    return AsyncMock(spec=EventStore)


@pytest.fixture
def handler(store: AsyncMock) -> ConfirmMemberPresenceHandler:
    return ConfirmMemberPresenceHandler(
        _event_store=store,
        _observations=MemberObservationFactory(),
        _validator=MemberCommandValidator(),
    )


async def test_confirm_repeated_observation_in_existing_period(
    handler: ConfirmMemberPresenceHandler,
    store: AsyncMock,
    command: ObserveGuildMemberCommand,
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    assert command.joined_at is not None
    opening = MemberEventFactory.opening(
        member.id,
        MemberObservationFactory().from_command(command),
        joined=True,
        joined_at=command.joined_at,
    )
    member.observe(opening)
    stream = MemberEvidenceAggregate(id=MemberEvidenceAggregate.new_stream_id())
    original = observation(member_key, 5)
    stream.observe(
        MemberJoinTimeObservedDomainEvent(
            aggregate_id=stream.id,
            key=member_key,
            evidence=MemberJoinEvidence(
                observation=original, joined_at=command.joined_at
            ),
        )
    )
    store.find_stream.side_effect = [stream.id, member.id]
    store.has_observation.side_effect = [False, True]
    store.load_many.return_value = {
        stream.id: stream.pull_events(),
        member.id: member.pull_events(),
    }

    await handler.handle(command)

    store.load_many.assert_awaited_once_with([member.id, stream.id])
    (event,) = store.save.await_args.args[0]
    assert isinstance(event, MemberPresenceConfirmedDomainEvent)
    assert event.membership_id == opening.id
    assert event.original_observation_id == original.observation_id
    assert event.evidence.observation == opening.observation
    store.save.assert_awaited_once_with(
        [event],
        expected_version=AggregateVersion(1),
        observation_id=command.observation_id,
    )


@pytest.mark.parametrize("recorded", [True, False])
async def test_skip_known_evidence_or_absent_member_fact(
    handler: ConfirmMemberPresenceHandler,
    store: AsyncMock,
    command: ObserveGuildMemberCommand,
    recorded: bool,
) -> None:
    store.has_observation.return_value = recorded
    await handler.handle(command)
    store.load_many.assert_not_awaited()
    store.save.assert_not_awaited()


async def test_validate_before_loading_streams(
    handler: ConfirmMemberPresenceHandler,
    store: AsyncMock,
    command: ObserveGuildMemberCommand,
) -> None:
    with pytest.raises(InvalidObservationException):
        await handler.handle(replace(command, source_key=""))

    await handler.handle(replace(command, joined_at=None))
    await handler.handle(replace(command, action="remove"))

    store.find_stream.assert_not_awaited()
    store.get_or_create_stream.assert_not_awaited()
    store.save.assert_not_awaited()
