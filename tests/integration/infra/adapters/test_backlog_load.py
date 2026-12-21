import asyncio
import os
from math import ceil
from statistics import median
from time import perf_counter

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from src.infra.adapters.metrics.backlog import BacklogReader
from tests.factories.backlog import add_backlog_jobs, seed_backlog_events

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load-backlog"
)

ROUNDS = 100
WARMUP = 10


async def _sample(reader: BacklogReader, active: int) -> float:
    start = perf_counter()
    snapshot = await reader.read()
    elapsed = (perf_counter() - start) * 1000

    assert {q.queue for q in snapshot.queues} == {"reassessment", "reevaluation"}

    for queue in snapshot.queues:
        assert queue.ready == active * 6 // 10
        assert queue.delayed == active * 2 // 10
        assert queue.failed == queue.manual == active // 10
        assert (queue.oldest_ready_at is None) == (active == 0)

    return elapsed


async def _measure(engine: AsyncEngine, active: int, completed: int) -> None:
    engines = [
        create_async_engine(engine.url, pool_pre_ping=True, pool_size=1, max_overflow=0)
        for _ in range(2)
    ]
    readers = [BacklogReader(_engine=item) for item in engines]

    timings: dict[int, list[float]] = {1: [], 2: []}

    try:
        for index in range(WARMUP + ROUNDS):
            order = (1, 2) if index % 2 == 0 else (2, 1)

            for replicas in order:
                values = await asyncio.gather(
                    *(_sample(reader, active) for reader in readers[:replicas])
                )

                if index >= WARMUP:
                    timings[replicas].extend(values)

        for replicas, samples in timings.items():
            samples.sort()
            print(
                f"active_per_queue={active} completed_per_queue={completed} "
                f"replicas={replicas} reads={len(samples)} "
                f"p50_ms={median(samples):.2f} "
                f"p95_ms={samples[ceil(len(samples) * 0.95) - 1]:.2f} "
                f"max_ms={samples[-1]:.2f}",
                flush=True,
            )
    finally:
        for item in engines:
            await item.dispose()


@pytest.mark.usefixtures("queue_request")
async def test_backlog_load(migration_engine: AsyncEngine) -> None:
    await seed_backlog_events(migration_engine)
    await _measure(migration_engine, 0, 0)

    await add_backlog_jobs(migration_engine, 0, 1, completed=False)
    await _measure(migration_engine, 1000, 0)

    await add_backlog_jobs(migration_engine, 100, 200, completed=True)
    await _measure(migration_engine, 1000, 100_000)

    await add_backlog_jobs(migration_engine, 1, 10, completed=False)
    await _measure(migration_engine, 10_000, 100_000)

    await add_backlog_jobs(migration_engine, 10, 100, completed=False)
    await _measure(migration_engine, 100_000, 100_000)
