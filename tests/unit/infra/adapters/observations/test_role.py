from dataclasses import replace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer

from src.application.command.role.observe_guild_role.handler import (
    ObserveGuildRoleCommandHandler,
)
from src.domain.event_store.base import EventStore
from src.domain.values.guild_role.base import RoleDetails
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.observations.role.factory import RoleCommandFactory
from src.infra.adapters.observations.role.handler import RoleObservedHandler


async def test_role_observation_preserves_sync_and_position_zero(
    container: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    factory = await container.get(RoleCommandFactory)
    event = replace(
        role_observed,
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=uuid4(),
    )
    command = factory.to_command(event)

    assert command.role_id == event.role_id
    assert command.guild_id == event.guild_id
    assert command.observation_id == event.observation_id
    assert command.sync_id == event.sync_id
    assert command.stream_position == event.stream_position
    assert command.source_key == event.source_key
    assert command.details == RoleDetails(name="Moderators", position=0)
    assert "Moderators" not in repr(command)

    deleted = replace(role_observed, action="delete", name=None, position=None)

    assert factory.to_command(deleted).details is None


async def test_invalid_role_observation_rejected_before_loading_history(
    container: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    store = AsyncMock(spec=EventStore)
    handler = RoleObservedHandler(
        _factory=await container.get(RoleCommandFactory),
        _observe=ObserveGuildRoleCommandHandler(
            _event_store=store,
            _assignments=AsyncMock(),
            _event_bus=AsyncMock(),
            _positions=AsyncMock(),
        ),
    )

    for event in (
        member_observed,
        replace(role_observed, event_id=UUID(int=0)),
        replace(role_observed, event_version=2),
        replace(role_observed, aggregate_id=str(uuid4())),
        replace(role_observed, aggregate_version=1),
        replace(
            role_observed, accurate_at=role_observed.accurate_at.replace(tzinfo=None)
        ),
        replace(role_observed, position=None),
        replace(role_observed, name=None),
        replace(role_observed, name=" "),
        replace(role_observed, position=-1),
        replace(role_observed, position=False),
        replace(role_observed, position=2**32),
        replace(role_observed, name=None, position=None),
        replace(role_observed, action="delete"),
        replace(role_observed, action="delete", name=None),
        replace(role_observed, action="snapshot"),
    ):
        with pytest.raises(InboxMessageRejectedException) as error:
            await handler.handle(event)

        assert error.value.event_id == event.event_id

    store.get_or_create_stream.assert_not_awaited()
