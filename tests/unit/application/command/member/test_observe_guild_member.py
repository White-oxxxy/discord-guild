from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from src.application.command.member.late import LateMemberResolver
from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    InvalidObservationException,
    ObservationIdentityConflictException,
)
from src.application.command.member.observe_guild_member.handler import (
    ObserveGuildMemberCommandHandler,
)
from src.application.command.member.validator import MemberCommandValidator
from src.application.ports.event_bus import EventBus
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.member import MemberFactTimeConfirmedDomainEvent
from src.domain.event_store.base import EventStore
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.values.member.base import MemberKey, Source
from src.domain.values.profile.base import MemberProfile
from tests.factories.history import observation, roles


@pytest.fixture
def command() -> ObserveGuildMemberCommand:
    return ObserveGuildMemberCommand(
        guild_id="11",
        user_id="22",
        source="gateway",
        source_key="session-1:42",
        action="update",
        delivery="resume",
        observed_at=datetime(2026, 12, 18, tzinfo=UTC),
        observation_id=uuid4(),
        stream_position=2**40,
    )


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("observation_id", UUID(int=0)),
        ("observation_id", "not-a-uuid"),
        ("guild_id", "0"),
        ("user_id", str(2**64)),
        ("user_id", 22),
        ("role_ids", ("33", "33")),
        ("role_ids", ("",)),
        ("role_ids", ["33"]),
        ("observed_at", datetime(2026, 12, 18)),
        ("joined_at", datetime(2026, 12, 18)),
        ("joined_at", datetime(2027, 1, 1, tzinfo=UTC)),
        ("discord_profile_occurred_at", datetime(2026, 12, 1, tzinfo=UTC)),
        ("member_profile", "wrong"),
        ("source_key", " "),
        ("source", "audit"),
        ("action", "snapshot"),
        ("delivery", "invalid"),
        ("sync_id", uuid4()),
        ("stream_position", True),
        ("stream_position", 0),
        ("stream_position", 2**64),
    ],
)
async def test_invalid_observation(
    command: ObserveGuildMemberCommand,
    name: str,
    value: Any,
) -> None:
    store = AsyncMock(spec=EventStore)
    bus = AsyncMock(spec=EventBus)
    handler = ObserveGuildMemberCommandHandler(
        _observations=MemberObservationFactory(),
        _event_store=store,
        _member_roles=AsyncMock(),
        _positions=AsyncMock(),
        _validator=MemberCommandValidator(),
        _late=AsyncMock(),
        _recovery=AsyncMock(),
        _event_bus=bus,
    )
    invalid = replace(command, **{name: value})

    with pytest.raises(InvalidObservationException):
        await handler.handle(invalid)

    store.get_or_create_stream.assert_not_awaited()
    bus.publish.assert_not_awaited()


@pytest.mark.parametrize(
    ("role_ids", "nickname"),
    [
        (("44",), "Alice"),
        (("33",), "Bob"),
        (("33",), None),
    ],
)
async def test_conflicting_snapshot_cannot_confirm_join_time(
    command: ObserveGuildMemberCommand,
    member: GuildMemberAggregate,
    member_key: MemberKey,
    role_ids: tuple[str, ...],
    nickname: str | None,
) -> None:
    first = observation(member_key, 1)

    for event in MemberEventFactory.from_observation(
        member,
        first,
        joined=False,
        roles=roles("33"),
        profile=MemberProfile(nickname="Alice"),
    ):
        member.observe(event)

    store = AsyncMock(spec=EventStore)
    store.get_or_create_stream.return_value = member.id
    store.has_observation.return_value = False
    store.load.return_value = member.pull_events()
    positions = AsyncMock()
    positions.latest_member_position.return_value = 3
    bus = AsyncMock(spec=EventBus)
    handler = ObserveGuildMemberCommandHandler(
        _observations=MemberObservationFactory(),
        _event_store=store,
        _member_roles=AsyncMock(),
        _positions=positions,
        _validator=MemberCommandValidator(),
        _late=LateMemberResolver(
            _validator=MemberCommandValidator(),
            _event_store=store,
            _positions=positions,
        ),
        _recovery=AsyncMock(),
        _event_bus=bus,
    )
    snapshot = replace(
        command,
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=uuid4(),
        stream_position=2,
        joined_at=first.observed_at,
        role_ids=role_ids,
        member_profile=MemberProfile(nickname=nickname),
    )

    with pytest.raises(ObservationIdentityConflictException):
        await handler.handle(snapshot)

    store.save.assert_not_awaited()
    bus.publish.assert_not_awaited()


def test_snapshot_requires_sync(command: ObserveGuildMemberCommand) -> None:
    snapshot = replace(
        command,
        action="snapshot",
        source="reconciliation",
        sync_id=uuid4(),
        delivery="import",
    )

    validator = MemberCommandValidator()
    validator.validate(snapshot)

    assert snapshot.stream_position == 2**40

    for sync_id in (None, UUID(int=0)):
        with pytest.raises(InvalidObservationException):
            validator.validate(replace(snapshot, sync_id=sync_id))


async def test_live_and_late_join_after_time_revocation(
    command: ObserveGuildMemberCommand,
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    first = observation(member_key, 1)
    opening = MemberEventFactory.opening(member.id, first, joined=False, joined_at=None)
    member.observe(opening)
    history = member.pull_events()
    exact = first.observed_at
    correction = MemberRevisionFactory.correction(
        history, opening.id, observation(member_key, 2), occurred_at=exact
    )
    assert correction is not None
    member.observe(correction)
    history.extend(member.pull_events())

    (revoked,) = MemberRevisionFactory.revoke_time(
        history,
        opening.id,
        replace(observation(member_key, 3), source=Source.RECONCILIATION),
        time_event_id=correction.id,
    )
    member.observe(revoked)
    history.extend(member.pull_events())

    resolver = LateMemberResolver(
        _event_store=AsyncMock(),
        _positions=AsyncMock(),
        _validator=MemberCommandValidator(),
    )
    with pytest.raises(ObservationIdentityConflictException):
        await resolver.resolve(
            replace(command, stream_position=2, joined_at=exact), history
        )

    changes = ObserveGuildMemberCommandHandler._member_events(
        replace(command, stream_position=4, joined_at=exact),
        member,
        observation(member_key, 4),
        history,
    )
    (confirmation,) = changes
    assert isinstance(confirmation, MemberFactTimeConfirmedDomainEvent)
    assert confirmation.revision == revoked.revision + 1
    assert confirmation.occurred_at == exact
