import os
from dataclasses import replace
from uuid import uuid4

import asyncpg
import pytest
from dishka import AsyncContainer
from sqlalchemy import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from tests.factories.observations import member_update
from tests.ioc.database import engine_provider


@pytest.mark.skipif(
    bool(os.getenv("TEST_COCKROACH_URL")), reason="Container-local backup only"
)
@pytest.mark.parametrize("incremental", [False, True])
async def test_history_identity_after_restore(
    incremental: bool,
    cockroach_url: str,
    queue_request: AsyncContainer,
    queue_database: str,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    directory = await queue_request.get(DirectoryObservationHandler)
    reader = await queue_request.get(MemberHistoryReader)
    guild = member_observed.guild_id
    departure = replace(member_update(member_observed), action="remove")

    async with session.begin():
        await directory.handle(member_observed)
        boundary = await reader.latest_position(guild)
        prefix = await reader.read_page(guild, after=0, through=boundary, limit=10)
        assert len(prefix) == boundary == 3

    url = make_url(cockroach_url)
    restored = f"test_{uuid4().hex}"
    backup = f"nodelocal://1/{restored}"
    admin = await asyncpg.connect(
        url.set(drivername="postgresql").render_as_string(hide_password=False)
    )
    engine = create_async_engine(url.set(database=restored))

    try:
        await admin.execute(f"BACKUP DATABASE {queue_database} INTO '{backup}'")

        async with session.begin():
            await directory.handle(departure)
            end = await reader.latest_position(guild)
            original = await reader.read_page(
                guild, after=boundary, through=end, limit=10
            )
            assert len(original) == end - boundary == 3

        if incremental:
            await admin.execute(
                f"BACKUP DATABASE {queue_database} INTO LATEST IN '{backup}'"
            )

        await admin.execute(
            f"RESTORE DATABASE {queue_database} FROM LATEST IN '{backup}' "
            f"WITH new_db_name = '{restored}'"
        )

        async with create_container(engine_provider(engine)) as app, app() as request:
            copy = await request.get(AsyncSession)
            handler = await request.get(DirectoryObservationHandler)
            history = await request.get(MemberHistoryReader)

            async with copy.begin():
                expected = prefix + original if incremental else prefix
                assert await history.latest_position(guild) == len(expected)
                assert (
                    await history.read_page(guild, after=0, through=end, limit=10)
                    == expected
                )

                await handler.handle(member_observed)
                assert await history.latest_position(guild) == len(expected)

                await handler.handle(departure)
                assert await history.latest_position(guild) == end
                replay = await history.read_page(
                    guild, after=boundary, through=end, limit=10
                )

            if incremental:
                convertor = await request.get(DirectoryEventConvertor)
                assert replay == original
                assert [convertor.to_outbox_event(row) for row in replay] == [
                    convertor.to_outbox_event(row) for row in original
                ]
                return

            for prior, current in zip(original, replay, strict=True):
                assert (
                    prior.observation_id
                    == current.observation_id
                    == departure.observation_id
                )
                assert prior.stream_position == current.stream_position
                assert prior.aggregate_id == current.aggregate_id
                assert prior.membership_id == current.membership_id
                assert prior.fact_id != current.fact_id
                assert prior.event_id != current.event_id
    finally:
        await engine.dispose()
        await admin.close()
