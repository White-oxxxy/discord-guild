from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.config import Process
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxBatchIntegrityException,
    OutboxMessageAlreadyExistException,
)
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.db.models.outbox import OutboxCounterModel, OutboxMessageModel
from tests.fixtures.commands_connection import configure_commands


@pytest.mark.parametrize("process", ["commands", "worker"])
@pytest.mark.parametrize("enabled", [False, True])
async def test_outbox_write_mode(
    process: Process,
    enabled: bool,
    queue_request: AsyncContainer,
    config_path: Path,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    configure_commands(config_path)

    if enabled:
        config_path.write_text(
            config_path.read_text().replace(
                "[outbox.write]\nenabled = false", "[outbox.write]\nenabled = true"
            )
        )

    second = replace(member_snapshot, event_id=uuid4())
    third = replace(member_snapshot, event_id=uuid4())

    async with create_container(process=process) as app, app() as request:
        session = await request.get(AsyncSession)
        outbox = await request.get(Outbox)

        async with session.begin():
            await outbox.add(member_snapshot)
            await outbox.add_many((second, third))

        with pytest.raises(OutboxMessageAlreadyExistException):
            async with session.begin():
                await outbox.add(second)

        with pytest.raises(OutboxBatchIntegrityException):
            async with session.begin():
                await outbox.add_many((replace(second, event_id=uuid4()), third))

    reader = await queue_request.get(AsyncSession)
    rows = await reader.execute(
        select(OutboxMessageModel.event_id, OutboxMessageModel.ordering_position)
    )
    counters = await reader.scalars(select(OutboxCounterModel.last_position))

    assert {event_id: position for event_id, position in rows} == {
        member_snapshot.event_id: 1 if enabled else None,
        second.event_id: 2 if enabled else None,
        third.event_id: 3 if enabled else None,
    }
    assert list(counters) == ([3] if enabled else [])
