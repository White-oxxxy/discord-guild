import asyncio
import os
from math import ceil
from statistics import median
from time import perf_counter

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.metrics.inbox_backlog import InboxBacklogReader
from tests.factories.backlog import seed_delayed_inbox

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load-inbox-backlog"
)


@pytest.mark.usefixtures("queue_request")
async def test_inbox_backlog_load(migration_engine: AsyncEngine) -> None:
    reader = InboxBacklogReader(_engine=migration_engine)

    async def sample(ready: bool) -> float:
        start = perf_counter()
        snapshot = await reader.read()
        elapsed = (perf_counter() - start) * 1000

        assert (snapshot.command is not None) is ready
        assert snapshot.evidence is None

        return elapsed

    async def measure(profile: str, *, ready: bool) -> None:
        await sample(ready)
        for replicas in (1, 2):
            samples: list[float] = []

            for _ in range(20):
                samples.extend(
                    await asyncio.gather(*(sample(ready) for _ in range(replicas)))
                )

            print(
                f"profile={profile} replicas={replicas} reads={len(samples)} "
                f"p50_ms={median(samples):.2f} "
                f"p95_ms={sorted(samples)[ceil(len(samples) * 0.95) - 1]:.2f} "
                f"max_ms={max(samples):.2f}",
                flush=True,
            )

    await measure("empty", ready=False)
    await seed_delayed_inbox(migration_engine, 10000)
    await measure("delayed", ready=False)

    async with migration_engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE inbox_deliveries SET next_attempt_at = NULL WHERE next_attempt_at IS NOT NULL"
            )
        )

    await measure("ready", ready=True)

    async with migration_engine.begin() as connection:
        await connection.execute(
            text("UPDATE inbox_deliveries SET status = 'PROCESSED'")
        )

    await measure("completed", ready=False)
