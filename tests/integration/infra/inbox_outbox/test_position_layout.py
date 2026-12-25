from dataclasses import replace

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.barrier_queue import add_barriers
from tests.factories.checkpoint import CheckpointWriter, StalePositionError, batch
from tests.factories.page_search import page_search
from tests.factories.position_layout import Layout, prepare_layout


@pytest.mark.parametrize("layout", list(Layout))
async def test_position_and_checkpoint(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    layout: Layout,
) -> None:
    table = await prepare_layout(migration_engine, layout)
    writer = CheckpointWriter(
        app=checkpoint_app, fenced=True, bulk=True, delivery_table=table
    )
    stale = await writer.acquire()
    start = await writer.acquire()
    a, b = batch(member_observed, start.offset, 2)
    a = replace(
        a,
        guild_id="1",
        stream_position=2**64 - 1,
        joined_at=member_observed.observed_at,
    )
    b = replace(b, guild_id="2", stream_position=1)
    with pytest.raises(StalePositionError):
        await writer.store(stale, [a, b])

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        async with session.begin():
            assert (
                await session.scalar(text("SELECT count(*) FROM inbox_deliveries")) == 0
            )
            assert (
                await session.scalar(text("SELECT count(*) FROM inbox_messages")) == 0
            )
            assert await writer.read(session) == start

        end = await writer.store(start, [a, b])
        end = await writer.store(end, [a, b])
        assert end.offset == start.offset + 4
        await add_barriers(migration_engine, 1, 1)

        async with session.begin():
            assert (
                await session.scalar(text("SELECT count(*) FROM inbox_deliveries")) == 3
            )
            if table is not None:
                rows = await session.execute(
                    text("""
                    SELECT queue_key, stream_position FROM inbox_deliveries ORDER BY queue_key
                """)
                )
                assert rows.all() == [("1", 2**64 - 1), ("1", 2**64 - 1), ("2", 1)]

            reader = SQLAlchemyInboxCandidateReader(session)
            with page_search("preflight", projected=table is not None):
                for sub in (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE):
                    page = await reader.read_page(
                        subscription=sub, blocked=None, cursor=None, size=16
                    )
                    assert [key.queue_key for _, key in page.heads] == (
                        ["2"] if sub is InboxSubscription.COMMAND else []
                    )
