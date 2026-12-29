import os
from collections.abc import Awaitable, Callable
from statistics import median
from time import perf_counter

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from tests.factories.projection_discovery import Discovery, ProjectionExperiment

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_PROJECTION_COST") != "1" or bool(os.getenv("TEST_COCKROACH_URL")),
    reason="Explicit discovery profile on temporary CockroachDB only",
)

GUILD = "999999"
SAMPLES = 15


async def measure(operation: Callable[[], Awaitable[None]]) -> float:
    await operation()
    timings = []

    for _ in range(SAMPLES):
        started = perf_counter()
        await operation()
        timings.append(perf_counter() - started)

    return median(timings) * 1000


@pytest.mark.parametrize("mode", list(Discovery))
async def test_discovery_cost(migration_engine: AsyncEngine, mode: Discovery) -> None:
    experiment = ProjectionExperiment(mode)
    await experiment.create(migration_engine)
    sessions = async_sessionmaker(migration_engine)

    async def write() -> None:
        async with sessions.begin() as writer:
            await experiment.append(writer, GUILD)

    async def read() -> None:
        assert await experiment.candidates(reader) == expected

    async def finish() -> None:
        async with sessions.begin() as worker:
            claimed = await experiment.claim(worker, GUILD)
            assert claimed is not None
            await experiment.finish(worker, GUILD, *claimed)

    async def cycle() -> None:
        await write()
        await finish()

    await write()
    pending_ms = await measure(write)
    await finish()
    cycle_ms = await measure(cycle)

    print(f"mode={mode} pending_write_ms={pending_ms:.3f} cycle_ms={cycle_ms:.3f}")

    for inactive in (0, 4096):
        if inactive:
            async with sessions.begin() as seed:
                await seed.execute(
                    text("""
                    INSERT INTO event_sequences (sequence_name, sequence_key, last_position)
                    SELECT 'member-history', CAST(i AS STRING), 1
                    FROM generate_series(100000, 104095) AS g(i)
                """)
                )
                await seed.execute(
                    text("""
                    INSERT INTO checkpoints (guild, applied)
                    SELECT sequence_key, last_position FROM event_sequences
                    WHERE sequence_key <> :guild
                """),
                    {"guild": GUILD},
                )

        expected = []
        async with sessions.begin() as reader:
            idle_ms = await measure(read)

        await write()
        expected = [GUILD]
        async with sessions.begin() as reader:
            ready_ms = await measure(read)
            plan = await reader.scalars(text("EXPLAIN ANALYZE " + experiment.query()))
            stats = [
                line.strip()
                for line in plan
                if "kv rows" in line.lower() or "rows read" in line.lower()
            ]

        print(
            f"mode={mode} inactive={inactive} idle_ms={idle_ms:.3f} "
            f"ready_ms={ready_ms:.3f} stats={stats}",
            flush=True,
        )
        await finish()
