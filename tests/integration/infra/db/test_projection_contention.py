import asyncio
import os
from enum import StrEnum
from statistics import median
from time import perf_counter

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.infra.adapters.transactional_manager.retry import (
    TransactionRetry,
    is_serialization_conflict,
)
from tests.factories.projection_discovery import Discovery, ProjectionExperiment

GUILD = "11"
WRITES = 48


class Cleanup(StrEnum):
    ALWAYS = "always"
    FINAL = "final"
    SEPARATE = "separate"


@pytest.mark.skipif(
    os.getenv("GUILD_PROJECTION_COST") != "1" or bool(os.getenv("TEST_COCKROACH_URL")),
    reason="Explicit contention profile on temporary CockroachDB only",
)
@pytest.mark.parametrize("cleanup", list(Cleanup))
@pytest.mark.parametrize("backlog", [True, False], ids=["backlog", "tail"])
async def test_busy_projection(
    migration_engine: AsyncEngine, backlog: bool, cleanup: Cleanup
) -> None:
    experiment = ProjectionExperiment(Discovery.TARGET)
    await experiment.create(migration_engine)
    sessions = async_sessionmaker(migration_engine)
    retry = TransactionRetry()
    initial = WRITES + 1 if backlog else 1
    page_size = 1 if backlog else 128

    async with sessions.begin() as seed:
        for _ in range(initial):
            await experiment.append(seed, GUILD)

    started = asyncio.Event()
    finished = asyncio.Event()
    writes = []
    pages = []
    applied = 0
    during = 0
    deletes = 0
    writer_attempts = 0
    worker_attempts = 0
    cleanup_attempts = 0
    cleanups = 0
    polls = 0
    exhausted = 0

    async def append() -> int:
        nonlocal writer_attempts
        writer_attempts += 1

        async with sessions.begin() as writer:
            return await experiment.append(writer, GUILD)

    async def produce() -> None:
        await started.wait()

        for index in range(WRITES):
            begin = perf_counter()
            position = await retry.run(append)
            writes.append(perf_counter() - begin)
            assert position == initial + index + 1

        finished.set()

    async def clear() -> None:
        nonlocal cleanup_attempts
        cleanup_attempts += 1

        async with sessions.begin() as session:
            await experiment.clear_completed(session, GUILD)

    async def process() -> tuple[int, int] | None:
        nonlocal worker_attempts, deletes
        worker_attempts += 1

        async with sessions.begin() as worker:
            claimed = await experiment.claim(worker, GUILD)
            if claimed is None:
                return None

            previous, head = claimed
            assert previous == applied
            through = min(previous + page_size, head)
            started.set()
            await asyncio.sleep(0.002)

            if cleanup == Cleanup.ALWAYS or (
                cleanup == Cleanup.FINAL and through == head
            ):
                deletes += 1
                await experiment.finish(worker, GUILD, previous, through)
            else:
                await experiment.advance(worker, GUILD, previous, through)

            return through, head

    async def consume() -> None:
        nonlocal applied, during, cleanups, polls, exhausted

        while applied < initial + WRITES:
            begin = perf_counter()
            polls += 1
            try:
                result = await retry.run(process)
            except DBAPIError as error:
                if not is_serialization_conflict(error):
                    raise

                exhausted += 1
                await asyncio.sleep(0.01)
                continue

            if result is None:
                await asyncio.sleep(0.001)
                continue

            through, head = result
            applied = through
            if not finished.is_set():
                during = applied

            if cleanup == Cleanup.SEPARATE and through == head:
                cleanups += 1
                await retry.run(clear)

            pages.append(perf_counter() - begin)

    async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
        tasks.create_task(produce())
        tasks.create_task(consume())

    async with sessions.begin() as reader:
        assert await experiment.candidates(reader) == []
        assert (
            await reader.scalar(text("SELECT applied FROM checkpoints"))
            == initial + WRITES
        )
        assert (
            await reader.scalar(text("SELECT last_position FROM event_sequences"))
            == initial + WRITES
        )

    print(
        f"backlog={backlog} cleanup={cleanup} during={during} "
        f"pages={len(pages)} deletes={deletes + cleanup_attempts} "
        f"writer_retries={writer_attempts - WRITES} worker_conflicts={worker_attempts - polls + exhausted} "
        f"exhausted={exhausted} cleanup_retries={cleanup_attempts - cleanups} "
        f"write_ms={median(writes) * 1000:.3f} page_ms={median(pages) * 1000:.3f}",
        flush=True,
    )
