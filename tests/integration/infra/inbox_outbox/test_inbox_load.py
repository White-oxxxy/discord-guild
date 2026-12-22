import asyncio
import os
from dataclasses import replace
from datetime import timedelta
from time import perf_counter
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.backlog import seed_delayed_inbox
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


async def _add_delayed_groups(
    session: AsyncSession,
    inbox: Inbox,
    item: GuildMemberObservedIntegrationEvent,
    groups: int,
) -> GuildMemberObservedIntegrationEvent:
    command = InboxSubscription.COMMAND
    row = InboxDeliveryModel

    for i in range(groups):
        item = replace(member_update(item), guild_id=str(1000 + i))
        await inbox.add(item, subscription=command)

    await session.execute(
        update(row)
        .where(row.subscription == command)
        .values(next_attempt_at=func.now() + timedelta(hours=1))
    )

    for i in range(groups):
        item = replace(member_update(item), guild_id=str(1000 + i))
        await inbox.add(item, subscription=command)

    return item


@pytest.mark.parametrize("groups", [0, 50, 500])
async def test_delayed_partitions(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    groups: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    command = InboxSubscription.COMMAND

    async with session.begin():
        item = await _add_delayed_groups(session, inbox, member_observed, groups)

        ready = replace(member_update(item), guild_id="99")
        await inbox.add(ready, subscription=command)

    statements = 0

    def count_statement(*args: object) -> None:
        nonlocal statements
        statements += 1

    engine = migration_engine.sync_engine
    samples: list[float] = []

    async with session.begin() as attempt:
        assert await inbox.get_next_pending(subscription=command) == ready
        await attempt.rollback()

    event.listen(engine, "before_cursor_execute", count_statement)

    try:
        for _ in range(20):
            async with session.begin() as attempt:
                started = perf_counter()
                assert await inbox.get_next_pending(subscription=command) == ready
                samples.append((perf_counter() - started) * 1000)
                await attempt.rollback()
    finally:
        event.remove(engine, "before_cursor_execute", count_statement)

    print(
        f"groups={groups} statements={statements / len(samples)} "
        f"p95_ms={sorted(samples)[18]:.2f}",
        flush=True,
    )
    assert statements == (7 if groups else 4) * len(samples)


async def test_concurrent_commits_behind_delayed_groups(
    queue_request: AsyncContainer,
    container: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    command = InboxSubscription.COMMAND
    row = InboxDeliveryModel
    groups = 500
    pairs = 20

    async with session.begin():
        item = await _add_delayed_groups(session, inbox, member_observed, groups)

        expected = []

        for i in range(pairs):
            item = replace(member_update(item), guild_id=str(2000 + i))
            following = member_update(item)
            other = replace(member_update(following), guild_id=str(3000 + i))
            expected.append((item, following, other))

            for delivery in (item, following, other):
                await inbox.add(delivery, subscription=command)

            item = other

    attempts = 0
    manager = await queue_request.get(TransactionalManager)

    async with (
        AsyncSession(migration_engine) as worker,
        container(context={AsyncSession: worker}) as request,
    ):
        second = await request.get(Inbox)
        completed: set[UUID] = set()
        independent = {first.event_id: other for first, _, other in expected}

        async def handle(message: BaseIntegrationEvent) -> None:
            nonlocal attempts
            attempts += 1
            other = independent[message.event_id]

            if other.event_id in completed:
                return

            async with worker.begin():
                assert await second.get_next_pending(subscription=command) == other
                await second.mark_as_processed(other.event_id, subscription=command)

            completed.add(other.event_id)

        processor = InboxProcessor(
            inbox,
            manager,
            handle,
            await queue_request.get(InboxCandidateReader),
            selector=(await queue_request.get(InboxSelectors)).command,
            subscription=command,
        )

        for first, following, other in expected:
            assert (
                await processor.process_with_recovery(delay_ms=2000)
                == MessageStatus.PROCESSED
            )
            assert other.event_id in completed

            async with session.begin():
                assert await inbox.get_next_pending(subscription=command) == following
                await inbox.mark_as_processed(following.event_id, subscription=command)

    print(f"pairs={pairs} handler_replays={attempts - pairs}", flush=True)
    assert attempts == pairs
    assert len(completed) == pairs

    async with session.begin():
        assert await inbox.get_next_pending(subscription=command) is None
        processed = await session.scalar(
            select(func.count())
            .select_from(row)
            .where(
                row.subscription == command,
                row.status == MessageStatus.PROCESSED,
                row.failure_count == 0,
            )
        )
        assert processed == 3 * pairs


@pytest.mark.parametrize("groups", [0, 500, 5000, 50000])
async def test_processor_backlog(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    groups: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    await seed_delayed_inbox(migration_engine, groups)

    expected = []
    handled: list[BaseIntegrationEvent] = []
    item = member_observed

    async with session.begin():
        for _ in range(21):
            item = member_update(item)
            await inbox.add(item, subscription=InboxSubscription.COMMAND)
            expected.append(item)

    async def handle(message: BaseIntegrationEvent) -> None:
        handled.append(message)

    processor = replace(processor, _handle=handle)
    assert await processor.process_next() == MessageStatus.PROCESSED
    samples = []

    for _ in range(20):
        started = perf_counter()
        assert await processor.process_next() == MessageStatus.PROCESSED
        samples.append((perf_counter() - started) * 1000)

    assert handled == expected
    assert await processor.process_next() is None
    print(f"processor groups={groups} p95_ms={sorted(samples)[18]:.2f}", flush=True)


@pytest.mark.parametrize(("busy", "delayed"), [(7, 0), (8, 0), (17, 0), (8, 50000)])
async def test_processor_behind_locked_groups(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    busy: int,
    delayed: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    command = InboxSubscription.COMMAND
    row = InboxDeliveryModel
    item = member_observed
    locked: list[UUID] = []
    handled: list[BaseIntegrationEvent] = []

    await seed_delayed_inbox(migration_engine, delayed)

    async with session.begin():
        for i in range(busy):
            item = replace(member_update(item), guild_id=str(90000 + i))
            locked.append(item.event_id)
            await inbox.add(item, subscription=command)

            item = member_update(item)
            await inbox.add(item, subscription=command)

        ready = replace(member_update(item), guild_id="99")
        await inbox.add(ready, subscription=command)

    async def handle(message: BaseIntegrationEvent) -> None:
        handled.append(message)

    statements = 0

    def count_statement(*args: object) -> None:
        nonlocal statements
        statements += 1

    processor = replace(processor, _handle=handle)
    engine = migration_engine.sync_engine

    async with AsyncSession(migration_engine) as worker, worker.begin():
        ids = await worker.scalars(
            select(row.id).where(row.subscription == command, row.event_id.in_(locked))
        )

        claimed = await worker.scalars(
            select(row.id).where(row.id.in_(ids.all())).with_for_update()
        )
        assert len(claimed.all()) == busy

        event.listen(engine, "before_cursor_execute", count_statement)

        try:
            async with asyncio.timeout(10):
                started = perf_counter()
                status = await processor.process_next()
                elapsed = (perf_counter() - started) * 1000
        finally:
            event.remove(engine, "before_cursor_execute", count_statement)

        print(
            f"busy={busy} delayed={delayed} sql={statements} status={status} ms={elapsed:.2f}",
            flush=True,
        )
        assert status == MessageStatus.PROCESSED
        assert handled == [ready]
        assert statements <= 2 * busy + 10
