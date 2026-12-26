import asyncio
import gc
import os
import sys
import tracemalloc
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import timedelta
from math import ceil
from pathlib import Path
from statistics import median
from time import perf_counter
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.candidates.models import InboxCandidateCursor
from src.infra.adapters.inbox_outbox.candidates.selector import InboxCandidateSelector
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import (
    InboxCandidateReader,
    InboxPageReader,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.session import WriteSession
from tests.factories.backlog import seed_delayed_inbox
from tests.factories.inbox_selector import BaselineProcessor, batch, make_selector
from tests.factories.observations import member_update
from tests.ioc.database import SessionContextProvider

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load-selector"
)

COMMAND = InboxSubscription.COMMAND


async def build_processor(
    request: AsyncContainer,
    selector: InboxCandidateSelector,
    handle: Callable[[BaseIntegrationEvent], Awaitable[None]],
) -> InboxProcessor:
    return replace(await request.get(InboxProcessor), selector=selector, _handle=handle)


@pytest.mark.parametrize(
    ("groups", "limit", "rounds"),
    [(groups, limit, 0) for groups in (1, 16) for limit in (0, 1, 8)]
    + [(1, 8, 2), (16, 8, 2), (16, 8, 4), (16, 8, 8)],
)
async def test_selector_backlog(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    groups: int,
    limit: int,
    rounds: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    await seed_delayed_inbox(migration_engine, 50000)
    item = member_observed
    expected: dict[UUID, str] = {}
    seen: dict[str, list[UUID]] = {}

    async with session.begin():
        for i in range(128):
            item = replace(member_update(item), guild_id=str(90000 + i % groups))
            expected[item.event_id] = item.guild_id
            await inbox.add(item, subscription=COMMAND)

    async def handle(message: BaseIntegrationEvent) -> None:
        seen.setdefault(expected[message.event_id], []).append(message.event_id)

    searches = 0

    def count(_conn: object, _cursor: object, statement: str, *args: object) -> None:
        nonlocal searches
        searches += int("DISTINCT ON" in statement)

    engine = migration_engine.sync_engine
    samples: list[float] = []
    first_round = 0.0
    event.listen(engine, "before_cursor_execute", count)

    try:
        selector = make_selector(rounds=rounds, limit=limit or 1)
        processor_type = InboxProcessor if limit else BaselineProcessor
        processor = processor_type(
            inbox,
            await queue_request.get(TransactionalManager),
            handle,
            await queue_request.get(InboxPageReader)
            if limit
            else await queue_request.get(InboxCandidateReader),
            subscription=COMMAND,
            selector=selector,
        )
        start = perf_counter()

        for _ in expected:
            before = perf_counter()
            assert await processor.process_next() == MessageStatus.PROCESSED
            samples.append(1000 * (perf_counter() - before))

            if len(seen) == groups and not first_round:
                first_round = 1000 * (perf_counter() - start)

    finally:
        event.remove(engine, "before_cursor_execute", count)

    assert len(seen) == groups

    for guild, ids in seen.items():
        assert ids == [key for key, value in expected.items() if value == guild]

    samples.sort()
    n = len(samples)
    assert searches > 0
    print(
        f"groups={groups} limit={limit} rounds={rounds} searches={searches}/{n} "
        f"p95_ms={samples[ceil(n * 0.95) - 1]:.2f} p99_ms={samples[ceil(n * 0.99) - 1]:.2f} "
        f"first_round_ms={first_round:.2f} total_ms={sum(samples):.2f}",
        flush=True,
    )


async def test_resume_after_129_busy_groups(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    item = member_observed
    locked = []
    handled = []

    async with session.begin():
        for i in range(129):
            item = replace(member_update(item), guild_id=str(90000 + i))
            await inbox.add(item, subscription=COMMAND)
            locked.append(item.event_id)

        ready = replace(member_update(item), guild_id="99")
        await inbox.add(ready, subscription=COMMAND)

    async def handle(message: BaseIntegrationEvent) -> None:
        handled.append(message)

    selector = make_selector()
    processor = await build_processor(queue_request, selector, handle)
    row = InboxDeliveryModel

    async with AsyncSession(migration_engine) as worker, worker.begin():
        ids = await worker.scalars(
            select(row.id).where(row.subscription == COMMAND, row.event_id.in_(locked))
        )
        claimed = await worker.scalars(
            select(row.id).where(row.id.in_(ids.all())).with_for_update()
        )
        assert len(claimed.all()) == 129

        async with asyncio.timeout(15):
            assert await processor.process_next() is None
            assert selector.cursor is not None
            assert await processor.process_next() == MessageStatus.PROCESSED
            assert handled == [ready]
            assert selector.cursor is None


async def test_late_head_retry_restart_and_stale_replica(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    container: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    await seed_delayed_inbox(migration_engine, 1)
    first = member_update(member_observed)
    earlier = member_update(first)
    last = member_update(earlier)
    other = replace(member_update(last), guild_id="99")
    attempts = []

    async with session.begin():
        for item in (first, last):
            await inbox.add(item, subscription=COMMAND)

    async def handle(message: BaseIntegrationEvent) -> None:
        attempts.append(message)

        if len(attempts) == 2:
            await session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

    selector = make_selector()
    processor = await build_processor(queue_request, selector, handle)
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert selector.processed == 1

    async with session.begin():
        await inbox.add(earlier, subscription=COMMAND)
        await inbox.add(other, subscription=COMMAND)

    assert await processor.process_next() == MessageStatus.PROCESSED
    assert attempts == [first, earlier, earlier]
    assert selector.processed == 1

    async with (
        WriteSession(migration_engine) as worker,
        container(context={AsyncSession: worker}) as request,
    ):
        replica = make_selector()
        second = await build_processor(request, replica, handle)
        assert await second.process_next() == MessageStatus.PROCESSED
        assert await processor.process_next() == MessageStatus.PROCESSED
        assert await second.process_next() is None

    assert attempts == [first, earlier, earlier, last, other]


@pytest.mark.parametrize("rounds", [2, 4])
def test_bounded_memory_after_churn(rounds: int) -> None:
    selector = make_selector(rounds=rounds)

    def cycle(count: int) -> int:
        for i in range(count):
            selector.load(batch(16, 16 * i))

            for remaining in range(16, 0, -1):
                assert len(selector.buffer) == remaining

                if remaining > 13:
                    head = selector.first()
                    assert head is not None
                    selector.finish(head[0], processed=True)

                head = selector.first()
                assert head is not None
                selector.finish(head[0], processed=False)

        gc.collect()
        return tracemalloc.get_traced_memory()[0]

    tracing = tracemalloc.is_tracing()

    if not tracing:
        tracemalloc.start()

    try:
        warm = cycle(250)
        retained = cycle(6250) - warm
        print(f"keys=100000 retained_delta_bytes={retained}", flush=True)
        assert retained < 128 * 1024
    finally:
        if not tracing:
            tracemalloc.stop()


async def test_expired_full_batch_wraps_in_same_poll(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    await seed_delayed_inbox(migration_engine, 1)
    item = member_observed
    expected = []
    handled = []
    now = 0.0

    async with session.begin():
        for i in range(16):
            item = replace(member_update(item), guild_id=str(90000 + i))
            await inbox.add(item, subscription=COMMAND)
            expected.append(item)

    async def handle(message: BaseIntegrationEvent) -> None:
        handled.append(message)

    selector = make_selector(clock=lambda: now)
    processor = await build_processor(queue_request, selector, handle)
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert selector.cursor is not None

    now = 1.0
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert handled == expected[:2]


async def test_shared_refill_and_subscription_shutdown(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    container: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    await seed_delayed_inbox(migration_engine, 1)
    item = member_observed
    expected = []
    handled = []

    async with session.begin():
        for i in range(16):
            item = replace(member_update(item), guild_id=str(90000 + i))
            await inbox.add(item, subscription=COMMAND)
            expected.append(item)

    async def handle(message: BaseIntegrationEvent) -> None:
        handled.append(message)

    evidence = InboxSubscription.EVIDENCE
    app = create_container(SessionContextProvider())
    selectors = await app.get(InboxSelectors)
    command, other = selectors.command, selectors.evidence

    try:
        page = batch(1, subscription=evidence)
        other.load(page)
        other.finish(page.heads[0][0], processed=True)

        async with (
            WriteSession(migration_engine) as worker,
            container(context={AsyncSession: worker}) as request,
        ):
            first = await build_processor(queue_request, command, handle)
            second = await build_processor(request, command, handle)
            results = await asyncio.gather(first.process_next(), second.process_next())

        assert results == [MessageStatus.PROCESSED] * 2
        assert handled == expected[:2]
        assert len(command.buffer) == 16
        assert command.cursor is not None
        assert command.processed == 2
        assert other.cursor is None
        assert other.processed == 1
        assert len(other.buffer) == 1
    finally:
        await app.close()

    for selector in (command, other):
        assert selector.cursor is None
        assert selector.processed == 0
        assert not selector.buffer


@pytest.mark.parametrize(
    ("groups", "rounds"), [(100, 2), (100, 4), (100, 8), (1000, 2), (1000, 4)]
)
async def test_mixed_pages(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    groups: int,
    rounds: int,
) -> None:
    await seed_delayed_inbox(migration_engine, 1)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    item = member_observed
    expected: dict[UUID, int] = {}
    seen: dict[int, list[UUID]] = {}

    async with session.begin():
        for guild in [*range(groups), *list(range(16)) * 7]:
            item = replace(member_update(item), guild_id=str(90000 + guild))
            await inbox.add(item, subscription=COMMAND)
            expected[item.event_id] = guild

    async def handle(message: BaseIntegrationEvent) -> None:
        seen.setdefault(expected[message.event_id], []).append(message.event_id)

    selector = make_selector(rounds=rounds)
    processor = await build_processor(queue_request, selector, handle)
    start = perf_counter()
    first_cold = first_round = 0

    for delivery in range(1, len(expected) + 1):
        assert await processor.process_next() == MessageStatus.PROCESSED
        assert len(selector.buffer) <= 16

        if 16 in seen and not first_cold:
            first_cold = delivery

        if len(seen) == groups and not first_round:
            first_round = delivery

    assert 0 < first_cold <= 16 * rounds + 1
    assert 0 < first_round <= groups + 16 * (rounds - 1)
    assert await processor.process_next() is None

    for guild, ids in seen.items():
        assert ids == [key for key, value in expected.items() if value == guild]

    print(
        f"groups={groups} rounds={rounds} first_cold={first_cold} "
        f"first_round={first_round} total_ms={1000 * (perf_counter() - start):.2f}",
        flush=True,
    )


@pytest.mark.parametrize(("rounds", "batches"), [(4, 100), (2, 100), (2, 500)])
async def test_live_replicas_with_rollbacks(
    rounds: int,
    batches: int,
    queue_request: AsyncContainer,
    container: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await seed_delayed_inbox(migration_engine, 1)
    writer = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    expected: dict[UUID, str] = {}
    pending_retry: set[UUID] = set()
    started: dict[UUID, float] = {}
    completed: dict[UUID, float] = {}
    failures = 0
    done = asyncio.Event()
    ready = asyncio.Event()
    counts = [0, 0]

    async def publish() -> None:
        item = member_observed

        for i in range(batches):
            async with writer.begin():
                for guild in [*range(8), 100 + i]:
                    item = replace(member_update(item), guild_id=str(90000 + guild))
                    expected[item.event_id] = item.guild_id

                    if len(expected) % 25 == 0:
                        pending_retry.add(item.event_id)

                    started[item.event_id] = perf_counter()
                    await inbox.add(item, subscription=COMMAND)

            ready.set()
            await asyncio.sleep(0.01)

        done.set()

    async def consume(index: int) -> None:
        await ready.wait()
        selected: list[UUID] = []

        async with (
            WriteSession(migration_engine) as session,
            container(context={AsyncSession: session}) as request,
        ):

            async def handle(message: BaseIntegrationEvent) -> None:
                nonlocal failures
                selected[:] = [message.event_id]

                if message.event_id in pending_retry:
                    pending_retry.remove(message.event_id)
                    failures += 1
                    await session.execute(
                        text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                    )

            selector = make_selector(rounds=rounds)
            processor = await build_processor(request, selector, handle)

            while not done.is_set() or len(completed) < len(expected):
                status = await processor.process_next()
                assert len(selector.buffer) <= 16

                if status is None:
                    await asyncio.sleep(0.005)
                    continue

                assert status == MessageStatus.PROCESSED
                identity = selected.pop()
                assert identity not in completed
                completed[identity] = perf_counter()
                counts[index] += 1

                if counts[index] % 100 == 0:
                    selector.reset()
                    selector = make_selector(rounds=rounds)
                    processor = await build_processor(request, selector, handle)

    async with asyncio.timeout(120), asyncio.TaskGroup() as tasks:
        tasks.create_task(publish())
        tasks.create_task(consume(0))
        tasks.create_task(consume(1))

    assert min(counts) > 0
    assert completed.keys() == expected.keys()
    assert failures == batches * 9 // 25
    row = InboxDeliveryModel

    async with writer.begin():
        stored = await writer.scalars(
            select(row.event_id).where(
                row.subscription == COMMAND, row.status == MessageStatus.PROCESSED
            )
        )
        assert set(stored) == completed.keys()

    cold = sorted(
        1000 * (completed[key] - started[key])
        for key, guild in expected.items()
        if int(guild) >= 90100
    )
    print(
        f"rounds={rounds} replicas={counts} forced_retries={failures} "
        f"cold_p95_ms={cold[ceil(batches * 0.95) - 1]:.2f} cold_max_ms={cold[-1]:.2f}",
        flush=True,
    )


async def test_due_group_behind_cursor_rejoins_next_sweep(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await seed_delayed_inbox(migration_engine, 1)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    row = InboxDeliveryModel
    due = member_update(member_observed)
    item = due
    handled = []

    async with session.begin():
        await inbox.add(due, subscription=COMMAND)
        await session.execute(
            update(row)
            .where(row.event_id == due.event_id)
            .values(next_attempt_at=func.now() + timedelta(days=1))
        )

        for i in range(32 * 6):
            item = replace(member_update(item), guild_id=str(90000 + i % 32))
            await inbox.add(item, subscription=COMMAND)

    async def handle(message: BaseIntegrationEvent) -> None:
        handled.append(message.event_id)

    selector = make_selector(rounds=2)
    processor = await build_processor(queue_request, selector, handle)
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert selector.cursor is not None

    async with session.begin():
        await session.execute(
            update(row)
            .where(row.event_id == due.event_id)
            .values(next_attempt_at=func.now() - timedelta(seconds=1))
        )

    for _ in range(64):
        assert await processor.process_next() == MessageStatus.PROCESSED

        if handled[-1] == due.event_id:
            break

    assert handled[-1] == due.event_id


async def test_process_crash_and_restart(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
) -> None:
    await seed_delayed_inbox(migration_engine, 1)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    expected = set()
    item = member_observed

    with config_path.open("a") as config:
        config.write("""
[inbox]
idle_interval_ms = 50
error_interval_ms = 200
shutdown_timeout_seconds = 5
""")

    async with session.begin():
        await session.execute(
            text("CREATE TABLE test_receipts (event_id UUID PRIMARY KEY)")
        )

        for i in range(32):
            item = replace(member_update(item), guild_id=str(90000 + i % 16))
            expected.add(item.event_id)
            await inbox.add(item, subscription=COMMAND)

    workers: list[asyncio.subprocess.Process] = []

    async def start(mode: str) -> asyncio.subprocess.Process:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "tests.factories.inbox_worker",
            mode,
            stdout=asyncio.subprocess.PIPE,
        )
        workers.append(process)
        return process

    try:
        async with asyncio.timeout(60):
            paused = await start("pause")
            assert paused.stdout is not None
            assert await paused.stdout.readline() == b"in_transaction\n"

            survivor = await start("drain")
            assert await survivor.wait() == 0

            paused.kill()
            await paused.wait()

            async with session.begin():
                partial = set(
                    await session.scalars(text("SELECT event_id FROM test_receipts"))
                )
                assert len(partial) == 30

            restarted = await start("drain")
            assert await restarted.wait() == 0
    finally:
        for process in workers:
            if process.returncode is None:
                process.kill()
                await process.wait()

    async with session.begin():
        receipts = set(
            await session.scalars(text("SELECT event_id FROM test_receipts"))
        )
        assert receipts == expected
        row = InboxDeliveryModel
        assert (
            set(
                await session.scalars(
                    select(row.event_id).where(
                        row.subscription == COMMAND,
                        row.status == MessageStatus.PROCESSED,
                    )
                )
            )
            == expected
        )


async def test_ready_page_cost(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
) -> None:
    await seed_delayed_inbox(migration_engine, 50000)
    reader = await queue_request.get(InboxCandidateReader)
    session = await queue_request.get(AsyncSession)
    row = InboxDeliveryModel

    async with session.begin():
        await session.execute(
            update(row)
            .where(row.next_attempt_at.is_not(None))
            .values(next_attempt_at=None)
        )

    async with session.begin():
        first = await reader.read_page(
            subscription=COMMAND, blocked=None, cursor=None, size=16
        )
        expected = await reader.find_batch(subscription=COMMAND)

    assert first.through is not None
    assert tuple(key for _, key in first.heads) == expected
    cursor = InboxCandidateCursor(after=first.heads[-1][0], through=first.through)
    samples: dict[str, list[float]] = {"batch": [], "first": [], "next": []}

    for i in range(12):
        for name in list(samples) if i % 2 else list(reversed(samples)):
            start = perf_counter()

            async with session.begin():
                if name == "batch":
                    assert await reader.find_batch(subscription=COMMAND) == expected
                else:
                    page = await reader.read_page(
                        subscription=COMMAND,
                        blocked=None,
                        cursor=cursor if name == "next" else None,
                        size=16,
                    )
                    assert len(page.heads) == 16

                    if name == "next":
                        assert page.heads[0][0] > first.heads[-1][0]
                    else:
                        assert page == first

            samples[name].append(1000 * (perf_counter() - start))

    for name, times in samples.items():
        print(
            f"ready=50000 query={name} median_ms={median(times):.2f} max_ms={max(times):.2f}",
            flush=True,
        )


@pytest.mark.parametrize("limit", [1, 8])
async def test_backdated_stream_cannot_monopolize_fast_path(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    limit: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    selector = make_selector(limit=limit)
    handled: list[UUID] = []
    hot: list[UUID] = []
    cold = [
        replace(member_update(member_observed), guild_id=str(90000 + i), action="add")
        for i in range(35)
    ]
    observations = {item.observation_id for item in cold}
    commands = await queue_request.get(InboxProcessor)
    selected: list[UUID] = []

    async def handle(message: BaseIntegrationEvent) -> None:
        await commands._handle(message)
        selected[:] = [message.event_id]

    processor = await build_processor(queue_request, selector, handle)

    async def consume() -> None:
        assert await processor.process_next() == MessageStatus.PROCESSED
        handled.append(selected.pop())
        assert len(selector.buffer) <= 16

    async with session.begin():
        for item in cold:
            await inbox.add(item, subscription=COMMAND)

    start = perf_counter()

    for i in range(80):
        timestamp = member_observed.observed_at - timedelta(seconds=i + 1)
        late = replace(
            member_update(member_observed),
            user_id=str(50000 + i),
            action="add",
            accurate_at=timestamp,
            observed_at=timestamp,
            stream_position=member_observed.stream_position - i,
            source_key=f"session-1:{member_observed.stream_position - i}",
        )

        async with session.begin():
            await inbox.add(late, subscription=COMMAND)

        observations.add(late.observation_id)
        hot.append(late.event_id)
        await consume()

    expected = {item.event_id for item in cold}
    assert expected.issubset(handled)
    assert handled[limit + 1] in expected

    for _ in cold:
        await consume()

    elapsed = perf_counter() - start
    assert await processor.process_next() is None
    assert len(handled) == len(set(handled))
    assert set(handled) == expected.union(hot)

    async with session.begin():
        stored = await session.scalars(select(DomainEventModel.observation_id))
        assert set(stored) == observations

    print(
        f"limit={limit} last_cold={max(handled.index(key) for key in expected) + 1} "
        f"observations={len(observations)} elapsed_s={elapsed:.2f}",
        flush=True,
    )
