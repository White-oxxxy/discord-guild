import asyncio
import os
from collections.abc import Iterator
from itertools import product
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription
from tests.factories.barrier_queue import add_barriers, plan_tables, prepare_queue
from tests.factories.guild_barrier import GuildBarrierProbe, Search
from tests.fixtures.sql_cluster import temporary_cluster


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


async def change_tail(engine: AsyncEngine, stop: asyncio.Event) -> int:
    writes = 0

    async with engine.connect() as conn:
        while not stop.is_set():
            async with conn.begin():
                await conn.execute(
                    text("""
                    UPDATE inbox_deliveries SET failure_count = failure_count + 1,
                        updated_at = now()
                    WHERE queue_key = '512' AND subscription = 'command'
                """)
                )
            writes += 1
            await asyncio.sleep(0.025)

    return writes


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated barrier comparison"
)
async def test_barrier_cost(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
) -> None:
    await prepare_queue(migration_engine, 512)
    sub = InboxSubscription.COMMAND
    params = list(product((False, True), Search))
    previous = 0
    calls = 0

    def count(*args: object) -> None:
        nonlocal calls
        calls += 1

    async with migration_engine.connect() as reader:
        event.listen(reader.sync_connection, "before_cursor_execute", count)
        async with AsyncSession(bind=reader) as session:
            for blocked in (0, 1, 64):
                if blocked:
                    await add_barriers(migration_engine, previous + 1, blocked)
                    previous = blocked

                expected = [str(guild) for guild in range(blocked + 1, blocked + 17)]
                samples: dict[tuple[bool, Search], list[float]] = {
                    key: [] for key in params
                }

                for projected, strategy in params:
                    probe = GuildBarrierProbe(session=session, projected=projected)
                    filtered = strategy == Search.DIRECT or blocked > 0
                    tables = await plan_tables(
                        migration_engine, probe.page(sub, filtered=filtered)
                    )
                    print(
                        f"\nphase=plan blocked={blocked} projected={projected} strategy={strategy.value} tables={tables}",
                        flush=True,
                    )

                stop = asyncio.Event()
                worker = asyncio.create_task(change_tail(migration_engine, stop))
                try:
                    for iteration in range(108):
                        shift = iteration % len(params)
                        for key in params[shift:] + params[:shift]:
                            projected, strategy = key
                            probe = GuildBarrierProbe(
                                session=session, projected=projected
                            )
                            before = calls
                            started = perf_counter()
                            async with session.begin():
                                result = await probe.candidates(sub, strategy)
                            elapsed = (perf_counter() - started) * 1000

                            assert result == expected
                            assert calls - before == (
                                1 if strategy == Search.DIRECT else 2
                            )
                            if iteration >= 8:
                                samples[key].append(elapsed)
                finally:
                    stop.set()
                    writes = await worker

                assert writes > 0
                for (projected, strategy), timings in samples.items():
                    timings.sort()
                    assert len(timings) == 100
                    print(
                        f"\nphase=barrier blocked={blocked} projected={projected} strategy={strategy.value}"
                        f" writes={writes} n=100 p50={timings[49]:.3f} p95={timings[94]:.3f} p99={timings[98]:.3f}",
                        flush=True,
                    )
