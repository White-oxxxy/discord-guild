from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest

from src.application.command.member.role_deletion import RoleAssignmentCloser
from src.application.command.role.observe_guild_role.command import (
    ObserveGuildRoleCommand,
)
from src.application.command.role.observe_guild_role.exception import (
    InvalidObservationException,
)
from src.application.command.role.observe_guild_role.handler import (
    ObserveGuildRoleCommandHandler,
)
from src.application.command.role.validator import validate_role
from src.application.dto.history import MemberRoleRevision
from src.application.event.member import GuildMemberSnapshot
from src.application.ports.event_bus import EventBus
from src.domain.event.role import GuildRoleDeletedDomainEvent
from src.domain.event_store.base import EventStore, StreamOpenResult
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild_role.base import RoleDetails


@pytest.fixture
def command() -> ObserveGuildRoleCommand:
    return ObserveGuildRoleCommand(
        guild_id="11",
        role_id="33",
        source="gateway",
        source_key="session-1:42",
        action="update",
        delivery="resume",
        observed_at=datetime(2026, 12, 18, tzinfo=UTC),
        observation_id=uuid4(),
        stream_position=2**40,
        details=RoleDetails(name="Mods", position=0),
    )


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("role_id", "0"),
        ("role_id", str(2**64)),
        ("guild_id", "bad"),
        ("observation_id", UUID(int=0)),
        ("observed_at", datetime(2026, 12, 18)),
        ("action", "delete"),
        ("action", "unknown"),
        ("source", "audit"),
        ("source_key", " "),
        ("delivery", "invalid"),
        ("stream_position", 0),
        ("stream_position", True),
        ("stream_position", 2**64),
        ("sync_id", uuid4()),
        ("details", None),
        ("details", "Mods"),
    ],
)
async def test_invalid_role_command_before_loading_history(
    command: ObserveGuildRoleCommand,
    name: str,
    value: Any,
) -> None:
    store = AsyncMock(spec=EventStore)
    handler = ObserveGuildRoleCommandHandler(
        _event_store=store,
        _assignments=AsyncMock(),
        _event_bus=AsyncMock(),
        _positions=AsyncMock(),
    )

    with pytest.raises(InvalidObservationException):
        await handler.handle(replace(command, **{name: value}))

    store.open_stream.assert_not_awaited()


def test_role_snapshot_requires_reconciliation_and_sync(
    command: ObserveGuildRoleCommand,
) -> None:
    snapshot = replace(
        command, action="snapshot", source="reconciliation", sync_id=uuid4()
    )
    validate_role(snapshot)

    for invalid in (
        replace(snapshot, source="gateway"),
        replace(snapshot, sync_id=None),
        replace(snapshot, sync_id=UUID(int=0)),
        replace(snapshot, details=None),
    ):
        with pytest.raises(InvalidObservationException):
            validate_role(invalid)


@pytest.mark.parametrize("assigned", [False, True])
async def test_delete_publishes_once_after_closing_assignments(
    command: ObserveGuildRoleCommand, assigned: bool
) -> None:
    store = AsyncMock(spec=EventStore)
    store.open_stream.return_value = StreamOpenResult(
        aggregate_id=EntityIdValue(uuid4()), created=True
    )
    positions = AsyncMock()
    positions.latest_role_position.return_value = 0

    assignments = AsyncMock(spec=RoleAssignmentCloser)
    publications = (
        (Mock(spec=GuildMemberSnapshot), Mock(spec=MemberRoleRevision))
        if assigned
        else ()
    )
    assignments.close.return_value = publications
    bus = AsyncMock(spec=EventBus)
    handler = ObserveGuildRoleCommandHandler(
        _event_store=store,
        _assignments=assignments,
        _event_bus=bus,
        _positions=positions,
    )

    await handler.handle(replace(command, action="delete", details=None))

    assignments.close.assert_awaited_once()
    deletion = assignments.close.await_args.args[0]
    assert isinstance(deletion, GuildRoleDeletedDomainEvent)
    assert store.save.await_args.args[0] == [deletion]

    if assigned:
        bus.publish.assert_awaited_once_with((*publications, deletion))
    else:
        bus.publish.assert_awaited_once_with(deletion)
