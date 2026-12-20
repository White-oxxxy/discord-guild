import asyncio
import os
from dataclasses import replace
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.observations import member_update

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load"
)


@pytest.mark.parametrize("workers", [10, 50, 100])
async def test_parallel_claims_per_guild(
    queue_request: AsyncContainer,
    container: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    workers: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    command = InboxSubscription.COMMAND
    expected = {}
    item = member_observed

    async with session.begin():
        for i in range(workers):
            guild = "11" if i < workers // 2 else "99"
            item = replace(member_update(item), user_id=str(1000 + i), guild_id=guild)
            expected.setdefault(guild, item.event_id)
            await inbox.add(item, subscription=command)

    engine = create_async_engine(
        migration_engine.url, pool_size=workers, max_overflow=0
    )
    barrier = asyncio.Barrier(workers)
    claims: list[UUID] = []

    async def claim() -> None:
        async with (
            engine.connect() as connection,
            AsyncSession(connection) as worker,
            container(context={AsyncSession: worker}) as request,
        ):
            queue = await request.get(Inbox)
            await barrier.wait()
            pending = await queue.get_next_pending(subscription=command)

            if pending is not None:
                claims.append(pending.event_id)

            await barrier.wait()
            await worker.rollback()

    try:
        async with asyncio.timeout(45), asyncio.TaskGroup() as group:
            for _ in range(workers):
                group.create_task(claim())
    finally:
        await engine.dispose()

    assert len(claims) == len(expected)
    assert set(claims) == set(expected.values())
    print(f"workers={workers} guilds={len(expected)} claims={len(claims)}", flush=True)
