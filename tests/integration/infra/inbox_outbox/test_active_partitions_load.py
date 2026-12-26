import asyncio
import os
from dataclasses import replace
from math import ceil
from time import perf_counter
from unittest.mock import patch
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.candidates.models import InboxCandidate
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import (
    TransactionRetry,
    is_serialization_conflict,
)
from tests.factories.backlog import seed_delayed_inbox
from tests.factories.inbox_partitions import PartitionPrototype, Variant
from tests.factories.inbox_selector import BaselineProcessor
from tests.factories.observations import member_update

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load-partitions"
)

COMMAND = InboxSubscription.COMMAND
VARIANTS: tuple[Variant, ...] = ("current", "heads", "active")


def report(
    name: str,
    samples: list[float],
    seconds: float,
    statements: int,
    retries: int | None = None,
) -> None:
    conflicts = f" retries={retries}" if retries is not None else ""
    values = sorted(samples)
    n = len(values)
    percentiles = [1000 * values[ceil(n * p / 100) - 1] for p in (50, 95, 99)]
    print(
        f"{name} n={n} ms={','.join(f'{v:.2f}' for v in percentiles)} "
        f"ops={n / seconds:.1f} sql={statements / n:.2f}{conflicts}",
        flush=True,
    )


@pytest.mark.parametrize("variant", VARIANTS)
async def test_partition_transitions(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    variant: Variant,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    projection = PartitionPrototype(session, variant)
    reader = (
        await queue_request.get(InboxCandidateReader)
        if variant == "current"
        else projection
    )
    first = member_update(member_observed)
    second = member_update(first)
    last = member_update(second)
    guild = first.guild_id

    async with session.begin():
        await projection.create()

    async with session.begin():
        for item in (second, last):
            await inbox.add(item, subscription=COMMAND)
            await projection.append(guild, item.event_id)

    async with session.begin() as attempt:
        (candidate,) = await reader.find_batch(subscription=COMMAND)
        assert await inbox.claim(candidate) == second
        await attempt.rollback()

    async with session.begin():
        assert (
            await inbox.defer_selected(delay_ms=600000, error_code="test")
            is DeferralOutcome.SAVED
        )
        await projection.refresh(guild)
        assert not await reader.find_batch(subscription=COMMAND)

    async with session.begin():
        await inbox.add(first, subscription=COMMAND)
        await projection.append(guild, first.event_id)
        assert await reader.find_batch(subscription=COMMAND) == (candidate,)
        assert await inbox.claim(candidate) == first
        await inbox.mark_as_failed(first.event_id, subscription=COMMAND)
        await projection.refresh(guild)
        assert not await reader.find_batch(subscription=COMMAND)

    async with session.begin():
        assert await inbox.requeue_failed(first.event_id, subscription=COMMAND)
        await projection.append(guild, first.event_id)
        assert await reader.find_batch(subscription=COMMAND) == (candidate,)
        assert await inbox.claim(candidate) == first
        await inbox.mark_as_processed(first.event_id, subscription=COMMAND)
        await projection.refresh(guild)
        assert not await reader.find_batch(subscription=COMMAND)

    async with session.begin():
        await session.execute(
            text("UPDATE inbox_deliveries SET next_attempt_at = now()")
        )
        await projection.refresh(guild)

    for item in (second, last):
        async with session.begin():
            assert await reader.find_batch(subscription=COMMAND) == (candidate,)
            assert await inbox.claim(candidate) == item
            await inbox.mark_as_processed(item.event_id, subscription=COMMAND)
            await projection.refresh(guild)

    async with session.begin():
        assert not await reader.find_batch(subscription=COMMAND)


@pytest.mark.parametrize("groups", [500, 5000, 50000, 100000])
async def test_partition_lookup(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    groups: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    current = await queue_request.get(InboxCandidateReader)
    await seed_delayed_inbox(migration_engine, groups)
    ready = member_update(member_observed)

    async with session.begin():
        await inbox.add(ready, subscription=COMMAND)

    readers: dict[str, InboxCandidateReader] = {"current": current}

    for variant in VARIANTS[1:]:
        prototype = PartitionPrototype(session, variant)
        async with session.begin():
            await prototype.create()

        async with session.begin():
            before = await prototype.size()

        started = perf_counter()
        async with session.begin():
            await prototype.restore()
        elapsed = perf_counter() - started

        async with session.begin():
            count = await session.scalar(
                text(f"SELECT count(*) FROM {prototype.table}")
            )
            assert count == groups + 1
            size = await prototype.size() - before
            assert size > 0

        print(
            f"restore {variant} groups={groups} ms={1000 * elapsed:.2f} bytes={size}",
            flush=True,
        )
        readers[variant] = prototype

    statements = 0

    def count_sql(*args: object) -> None:
        nonlocal statements
        statements += 1

    engine = migration_engine.sync_engine
    samples: dict[str, list[float]] = {name: [] for name in readers}
    counts = dict.fromkeys(readers, 0)
    event.listen(engine, "before_cursor_execute", count_sql)

    try:
        for i in range(103):
            for name in VARIANTS if i % 2 else reversed(VARIANTS):
                statements = 0
                started = perf_counter()
                async with session.begin():
                    (candidate,) = await readers[name].find_batch(subscription=COMMAND)
                elapsed = perf_counter() - started
                assert candidate.queue_key == ready.guild_id

                if i >= 3:
                    samples[name].append(elapsed)
                    counts[name] += statements
    finally:
        event.remove(engine, "before_cursor_execute", count_sql)

    for name, timings in samples.items():
        report(f"lookup groups={groups} {name}", timings, sum(timings), counts[name])


@pytest.mark.parametrize("variant", VARIANTS)
async def test_partition_writes(
    queue_request: AsyncContainer,
    container: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    variant: Variant,
) -> None:
    session = await queue_request.get(AsyncSession)
    projection = PartitionPrototype(session, variant)
    engine = migration_engine.sync_engine

    async with session.begin():
        await projection.create()

    statements = 0
    attempts = 0

    def count_sql(*args: object) -> None:
        nonlocal statements
        statements += 1

    for scenario in ("single", "many", "race"):
        barrier = asyncio.Barrier(4)
        exhausted = 0
        samples: list[float] = []
        start_times: list[float] = []
        finish_times: list[float] = []
        rounds = 50
        items = []
        item = member_observed

        for i in range(4 * (rounds + 1)):
            if scenario == "single":
                guild = "11"
            elif scenario == "many":
                guild = str(5000 + i)
            else:
                guild = str(8000 + i % 2)

            item = replace(member_update(item), guild_id=guild)
            items.append(item)

        if scenario == "race":
            inbox = await queue_request.get(Inbox)
            async with session.begin():
                for initial in items[:2]:
                    await inbox.add(initial, subscription=COMMAND)
                    await projection.append(initial.guild_id, initial.event_id)

        async def run(index: int) -> None:
            nonlocal exhausted
            async with (
                AsyncSession(migration_engine) as db,
                container(context={AsyncSession: db}) as request,
            ):
                target = await request.get(Inbox)
                view = PartitionPrototype(db, variant)
                retry = TransactionRetry()

                async def apply(item: GuildMemberObservedIntegrationEvent) -> None:
                    nonlocal attempts
                    attempts += 1

                    async with db.begin():
                        if scenario == "race" and index >= 2:
                            candidate = InboxCandidate(
                                subscription=COMMAND,
                                source_context=item.source_context,
                                aggregate_type=item.aggregate_type,
                                queue_key=item.guild_id,
                            )
                            assert await target.claim(candidate) == item
                            await target.mark_as_processed(
                                item.event_id, subscription=COMMAND
                            )
                            await view.refresh(item.guild_id)
                        else:
                            await target.add(item, subscription=COMMAND)
                            await view.append(item.guild_id, item.event_id)

                async with db.begin():
                    await db.execute(text("SELECT 1"))

                await barrier.wait()
                start_times.append(perf_counter())

                for r in range(rounds):
                    offset = r * 4 + index
                    if scenario == "race":
                        offset = (r + 1) * 4 + index if index < 2 else r * 4 + index - 2
                        await barrier.wait()

                    started = perf_counter()
                    try:
                        await retry.run(lambda pos=offset: apply(items[pos]))
                    except DBAPIError as error:
                        if not is_serialization_conflict(error):
                            raise

                        exhausted += 1
                        await retry.run(lambda pos=offset: apply(items[pos]))
                    samples.append(perf_counter() - started)

                finish_times.append(perf_counter())

        statements = attempts = 0
        event.listen(engine, "before_cursor_execute", count_sql)

        try:
            async with asyncio.timeout(90), asyncio.TaskGroup() as group:
                for index in range(4):
                    group.create_task(run(index))
        finally:
            event.remove(engine, "before_cursor_execute", count_sql)

        report(
            f"{scenario} {variant} exhausted={exhausted}",
            samples,
            max(finish_times) - min(start_times),
            statements - 4,
            attempts - len(samples),
        )
        assert len(samples) == rounds * 4

        async with session.begin():
            pending = await session.scalar(
                text("SELECT count(*) FROM inbox_deliveries WHERE status='PENDING'")
            )
            assert pending == {"single": 200, "many": 400, "race": 402}[scenario]

            if variant != "current":
                expected = await session.execute(
                    text(f"""
                    SELECT DISTINCT ON (queue_key) queue_key,
                        coalesce(next_attempt_at, TIMESTAMPTZ '1970-01-01')
                        {projection.position}
                    FROM inbox_deliveries WHERE status='PENDING'
                    ORDER BY queue_key, event_created_at, id
                """)
                )
                extra = ", head_created_at, head_id" if variant == "heads" else ""
                actual = await session.execute(
                    text(f"""
                    SELECT queue_key, available_at {extra} FROM {projection.table}
                    ORDER BY queue_key
                """)
                )
                assert actual.all() == expected.all()


@pytest.mark.parametrize("groups", [0, 50000])
async def test_partition_process(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    groups: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    base = await queue_request.get(InboxProcessor)
    current = await queue_request.get(InboxCandidateReader)
    await seed_delayed_inbox(migration_engine, groups)
    engine = migration_engine.sync_engine
    statements = 0
    mark = inbox.mark_as_processed

    def count_sql(*args: object) -> None:
        nonlocal statements
        statements += 1

    for variant in VARIANTS:
        projection = PartitionPrototype(session, variant)
        reader = current if variant == "current" else projection
        expected = []
        handled: list[BaseIntegrationEvent] = []
        item = member_observed

        async with session.begin():
            for _ in range(103):
                item = member_update(item)
                expected.append(item)
                await inbox.add(item, subscription=COMMAND)
            await projection.create()

        if variant != "current":
            async with session.begin():
                await projection.restore()

        async def handle(message: BaseIntegrationEvent) -> None:
            handled.append(message)

        async def finish(event_id: UUID, *, subscription: InboxSubscription) -> None:
            await mark(event_id, subscription=subscription)
            await projection.refresh(member_observed.guild_id)

        processor = BaselineProcessor(
            inbox,
            base._transactional_manager,
            handle,
            reader,
            subscription=COMMAND,
            selector=base.selector,
        )
        samples = []
        with patch.object(inbox, "mark_as_processed", finish):
            for _ in range(3):
                assert await processor.process_next() == MessageStatus.PROCESSED

            statements = 0
            event.listen(engine, "before_cursor_execute", count_sql)
            try:
                for _ in range(100):
                    started = perf_counter()
                    assert await processor.process_next() == MessageStatus.PROCESSED
                    samples.append(perf_counter() - started)
            finally:
                event.remove(engine, "before_cursor_execute", count_sql)

        assert handled == expected
        assert await processor.process_next() is None
        report(f"process groups={groups} {variant}", samples, sum(samples), statements)
