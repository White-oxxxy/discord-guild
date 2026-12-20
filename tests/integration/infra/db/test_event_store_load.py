import asyncio
import os
from collections import Counter
from dataclasses import dataclass
from math import ceil
from time import perf_counter
from uuid import UUID

import pytest
from alembic import command
from alembic.config import Config
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.domain.event.member import GuildMemberDiscoveredDomainEvent
from src.domain.event_store.base import MEMBER_HISTORY, EventStore
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import MemberKey
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.models.event_store import (
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)
from tests.factories.member_history import make_discovery

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load"
)

OPERATIONS = 200
COORDINATED = os.getenv("GUILD_LOAD_UNCOORDINATED") != "1"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Sample:
    event_id: UUID
    latency_ms: float
    attempts: int
    committed: bool


async def _append(
    session: AsyncSession,
    store: EventStore,
    retry: TransactionRetry,
    event: GuildMemberDiscoveredDomainEvent,
) -> Sample:
    attempts = 0

    async def write() -> None:
        nonlocal attempts
        attempts += 1

        async with session.begin():
            await store.save([event], expected_version=AggregateVersion.initial())

    start = perf_counter()
    committed = True

    partition = (MEMBER_HISTORY, event.observation.key.guild_id.value)

    try:
        await retry.run(write, partition=partition if COORDINATED else None)
    except DBAPIError as err:
        if getattr(err.orig, "sqlstate", None) != "40001":
            raise

        committed = False

    return Sample(
        event_id=event.id,
        latency_ms=(perf_counter() - start) * 1000,
        attempts=attempts,
        committed=committed,
    )


@pytest.mark.parametrize(
    ("workers", "shared"),
    [
        (1, True),
        (10, True),
        (50, True),
        (100, True),
        (10, False),
        (50, False),
        (100, False),
    ],
)
async def test_concurrent_member_writes(
    migration_engine: AsyncEngine,
    container: AsyncContainer,
    workers: int,
    shared: bool,
) -> None:
    await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")
    events = [
        make_discovery(
            MemberKey(
                guild_id=GuildDiscordIdValue(
                    str(1000 if shared else 1000 + i % workers)
                ),
                user_id=UserDiscordIdValue(str(2000 + i)),
            )
        )
        for i in range(OPERATIONS)
    ]

    async with AsyncSession(migration_engine) as seed, seed.begin():
        for event in events:
            stream = AggregateStreamModelConvertor.from_event(event)
            stream.current_version = 0
            seed.add(stream)

    engine = create_async_engine(
        migration_engine.url, pool_size=workers, max_overflow=0
    )
    ready = asyncio.Barrier(workers + 1)
    start = asyncio.Event()
    finished = asyncio.Barrier(workers + 1)
    samples: list[Sample] = []

    async def run(index: int) -> None:
        async with (
            engine.connect() as connection,
            AsyncSession(connection) as session,
            container(context={AsyncSession: session}) as request,
        ):
            store = await request.get(EventStore)
            retry = await request.get(TransactionRetry)
            await ready.wait()
            await start.wait()

            for event in events[index::workers]:
                samples.append(await _append(session, store, retry, event))

            await finished.wait()

    try:
        async with asyncio.TaskGroup() as group:
            for index in range(workers):
                group.create_task(run(index))

            await ready.wait()
            started = perf_counter()
            start.set()
            await finished.wait()
            elapsed = perf_counter() - started
    finally:
        await engine.dispose()

    committed = {s.event_id for s in samples if s.committed}
    latencies = sorted(s.latency_ms for s in samples)
    retries = sum(s.attempts - 1 for s in samples)
    retried = sum(s.attempts > 1 for s in samples)

    print(
        f"coordinated={COORDINATED} workers={workers} guilds={1 if shared else workers} "
        f"committed={len(committed)}/{OPERATIONS} ops/s={len(committed) / elapsed:.1f} "
        f"p95_ms={latencies[ceil(OPERATIONS * 0.95) - 1]:.1f} "
        f"p99_ms={latencies[ceil(OPERATIONS * 0.99) - 1]:.1f} "
        f"retried={retried} retries={retries}",
        flush=True,
    )

    assert len(samples) == OPERATIONS
    expected = {
        event.id: event.observation.key.guild_id.value
        for event in events
        if event.id in committed
    }
    counts = Counter(expected.values())

    async with AsyncSession(migration_engine) as session:
        assert (
            set(await session.scalars(select(DomainEventModel.event_id))) == committed
        )
        entries = (await session.scalars(select(EventSequenceEntryModel))).all()
        counters = (await session.scalars(select(EventSequenceModel))).all()

    assert len(entries) == len(committed)
    assert {e.domain_event_id: e.sequence_key for e in entries} == expected
    assert {c.sequence_key: c.last_position for c in counters} == counts
    assert {(e.sequence_key, e.position) for e in entries} == {
        (key, position)
        for key, count in counts.items()
        for position in range(1, count + 1)
    }
    assert len(committed) == OPERATIONS, "Serialization retry budget exhausted"
