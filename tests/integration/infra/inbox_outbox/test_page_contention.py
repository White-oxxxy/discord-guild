import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from time import monotonic
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import prepare_progress
from tests.factories.barrier_queue import add_barriers
from tests.factories.claim_contention import cached_processor, measure_claim
from tests.factories.claim_limit import ClaimLimit, ClaimWait, limited_processor
from tests.factories.depth_search import PageQuery
from tests.factories.observations import member_update
from tests.factories.page_search import page_search
from tests.ioc.database import engine_provider


@asynccontextmanager
async def worker_scope(engine: AsyncEngine) -> AsyncIterator[AsyncContainer]:
    pool = create_async_engine(
        engine.url, pool_size=1, max_overflow=0, connect_args={"command_timeout": 1}
    )
    try:
        async with create_container(engine_provider(pool)) as app, app() as request:
            yield request
    finally:
        await pool.dispose()


@pytest.mark.migrated_queue
@pytest.mark.parametrize(
    "query,candidate_key,limit",
    [
        (PageQuery.IDS, True, ClaimLimit.DEFAULT),
        (PageQuery.IDS, False, ClaimLimit.DEFAULT),
        (PageQuery.SEMI, True, ClaimLimit.DEFAULT),
        (PageQuery.SEMI, False, ClaimLimit.DEFAULT),
        (PageQuery.IDS, True, ClaimLimit.STATEMENT),
        (PageQuery.IDS, True, ClaimLimit.CLIENT),
    ],
)
@pytest.mark.parametrize("cancel", [False, True])
@pytest.mark.parametrize("expire", [True, False])
async def test_same_cached_head(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    query: PageQuery,
    cancel: bool,
    expire: bool,
    candidate_key: bool,
    limit: ClaimLimit,
) -> None:
    await prepare_progress(migration_engine)
    await add_barriers(migration_engine, 77, 77)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    first = replace(member_observed, stream_position=101)
    following = member_update(first)
    other = replace(
        member_update(following), guild_id="99", user_id="88", stream_position=101
    )

    async with session.begin():
        for item in (first, following, other):
            await inbox.add(item, subscription=InboxSubscription.COMMAND)

    acquired = asyncio.Event()
    release = asyncio.Event()
    handled: list[UUID] = []
    wait = ClaimWait(mode=limit, limit_ms=500)

    async def hold(event: BaseIntegrationEvent) -> None:
        assert event.event_id == first.event_id
        acquired.set()
        await release.wait()

    async def record(event: BaseIntegrationEvent) -> None:
        if limit is not ClaimLimit.DEFAULT and event.event_id == other.event_id:
            current = await right.get(AsyncSession)
            assert current.in_transaction()
            await current.execute(text("SELECT pg_sleep(0.65)"))

        handled.append(event.event_id)

    with page_search("preflight", query=query):
        async with (
            worker_scope(migration_engine) as left,
            worker_scope(migration_engine) as right,
        ):
            owner = await cached_processor(left)
            peer = await cached_processor(
                right, expire=expire, candidate_key=candidate_key
            )
            peer = limited_processor(peer, wait)
            if expire and limit is not ClaimLimit.DEFAULT:
                ttl = peer.selector.buffer.settings.candidate_ttl_ms / 1000
                peer.selector.buffer.clock = lambda: monotonic() + ttl * wait.skips

            owner._handle = hold
            peer._handle = record

            async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
                task = tasks.create_task(owner.process_next())
                await acquired.wait()

                try:
                    status = await peer.process_with_recovery(delay_ms=2000)
                except TimeoutError:
                    assert limit is ClaimLimit.DEFAULT
                    assert not handled
                    assert not peer._inbox.has_selection
                    remaining = peer.selector.first()
                    if expire:
                        assert remaining is None
                    else:
                        assert remaining is not None
                        assert remaining[1].queue_key == "99"

                    status = await peer.process_with_recovery(delay_ms=2000)

                assert status is MessageStatus.PROCESSED
                assert handled == [other.event_id]
                assert not task.done()
                assert wait.skips == int(limit is not ClaimLimit.DEFAULT)

                if cancel:
                    task.cancel()
                else:
                    release.set()

            if cancel:
                assert task.cancelled()
                assert await peer.process_next() is MessageStatus.PROCESSED
                assert handled == [other.event_id, first.event_id]
            else:
                assert task.result() is MessageStatus.PROCESSED

            assert await peer.process_next() is MessageStatus.PROCESSED
            assert handled[-1] == following.event_id
            assert await peer.process_next() is None

    row = InboxDeliveryModel
    async with session.begin():
        result = await session.execute(
            select(row.status, row.failure_count, row.next_attempt_at).where(
                row.subscription == InboxSubscription.COMMAND
            )
        )
        assert result.all() == [(MessageStatus.PROCESSED, 0, None)] * 3


@pytest.mark.migrated_queue
@pytest.mark.parametrize("hold_ms", [100, 1500])
@pytest.mark.parametrize("candidate_key", [False, True])
async def test_runner_wait_for_available_group(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    candidate_key: bool,
    hold_ms: int,
) -> None:
    trace = await measure_claim(
        queue_request,
        migration_engine,
        member_observed,
        hold_ms=hold_ms,
        candidate_key=candidate_key,
    )
    print(f"\nhold={hold_ms} key={candidate_key} {trace}")
    assert trace.lookups == 0 if candidate_key else trace.lookups >= 1
