from dataclasses import replace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer

from src.application.command.directory_sync.observe_guild_directory_sync.handler import (
    ObserveGuildDirectorySyncCommandHandler,
)
from src.domain.event_store.base import EventStore
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildDirectorySyncObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.observations.directory_sync.factory import (
    DirectorySyncCommandFactory,
)
from src.infra.adapters.observations.directory_sync.handler import (
    DirectorySyncObservedHandler,
)
from tests.factories.observations import finish_sync


async def test_invalid_sync_rejected_before_loading_history(
    container: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    store = AsyncMock(spec=EventStore)
    handler = DirectorySyncObservedHandler(
        _factory=await container.get(DirectorySyncCommandFactory),
        _observe=ObserveGuildDirectorySyncCommandHandler(
            _event_store=store, _check=AsyncMock()
        ),
    )
    start = directory_sync
    completed = finish_sync(start)
    failed = finish_sync(start, failure_code="forbidden")

    for event in (
        role_observed,
        replace(start, event_version=2),
        replace(start, aggregate_id=str(uuid4())),
        replace(start, event_id=UUID(int=0)),
        replace(start, sync_id=UUID(int=0), source_key=f"{UUID(int=0)}:started"),
        replace(start, source="gateway"),
        replace(start, source_key=f"{start.sync_id}:completed"),
        replace(start, item_count=0),
        replace(start, failure_code="forbidden"),
        replace(completed, item_count=None),
        replace(completed, item_count=False),
        replace(completed, item_count=-1),
        replace(completed, item_count=2**32),
        replace(completed, failure_code="forbidden"),
        replace(failed, failure_code=None),
        replace(failed, failure_code=""),
        replace(failed, failure_code="HTTP 403: unexpected response"),
        replace(failed, failure_code="x" * 65),
        replace(failed, item_count=0),
    ):
        with pytest.raises(InboxMessageRejectedException) as error:
            await handler.handle(event)

        assert error.value.event_id == event.event_id

    store.get_or_create_stream.assert_not_awaited()
    store.save.assert_not_awaited()
