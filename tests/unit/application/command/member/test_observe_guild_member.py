from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    InvalidObservationException,
)
from src.application.command.member.observe_guild_member.handler import (
    ObserveGuildMemberCommandHandler,
)
from src.application.command.member.validator import validate_member
from src.application.ports.event_bus import EventBus
from src.domain.event_store.base import EventStore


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
        _event_store=store,
        _member_roles=AsyncMock(),
        _positions=AsyncMock(),
        _event_bus=bus,
    )
    invalid = replace(command, **{name: value})

    with pytest.raises(InvalidObservationException):
        await handler.handle(invalid)

    store.get_or_create_stream.assert_not_awaited()
    bus.publish.assert_not_awaited()


def test_snapshot_requires_sync(command: ObserveGuildMemberCommand) -> None:
    snapshot = replace(
        command,
        action="snapshot",
        source="reconciliation",
        sync_id=uuid4(),
        delivery="import",
    )

    validate_member(snapshot)

    assert snapshot.stream_position == 2**40

    for sync_id in (None, UUID(int=0)):
        with pytest.raises(InvalidObservationException):
            validate_member(replace(snapshot, sync_id=sync_id))
