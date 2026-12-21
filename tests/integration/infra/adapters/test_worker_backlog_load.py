import asyncio
import logging
import os
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import UTC, datetime
from itertools import permutations
from math import ceil
from pathlib import Path
from statistics import median
from time import perf_counter
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.presentation.taskiq import ReviewProvider
from src.domain.event.member import MemberFactTimeRevokedDomainEvent
from src.domain.event.member_reconciliation import MemberReassessmentOpenedDomainEvent
from src.infra.adapters.event_store.metrics import ReviewMetrics
from src.infra.adapters.event_store.processor import MemberReassessmentProcessor
from src.infra.adapters.metrics.backlog import BacklogReader
from src.infra.adapters.transactional_manager import retry
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.outbox import OutboxMessageModel
from src.presentation.taskiq.batch import ReviewBatch
from tests.factories.backlog import add_backlog_jobs, seed_backlog_events
from tests.fixtures.member_reassessment import prepare_reassessment

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load-worker-backlog"
)

WORKERS = 2
JOBS_PER_WORKER = 5
ORDERS = list(permutations((0, 1, 2))) * 2
WARMUP = 1
TOTAL = (len(ORDERS) + WARMUP) * 3 * WORKERS * JOBS_PER_WORKER


@dataclass(
    slots=True,
    kw_only=True,
)
class Measurements:
    latencies: list[float] = field(default_factory=list)
    completed: list[float] = field(default_factory=list)
    empty_polls: int = 0
    elapsed: float = 0
    serialization_retries: int = 0
    optimistic_retries: int = 0


async def _prepare(app: AsyncContainer, index: int) -> UUID:
    async with app() as request:
        command = await prepare_reassessment(request, str(1000 + index))
        return command.result_event_id


async def _process(app: AsyncContainer, result: Measurements) -> None:
    for _ in range(JOBS_PER_WORKER):
        start = perf_counter()

        async with asyncio.timeout(5):
            while True:
                poll = perf_counter()
                async with app() as request:
                    processor = await request.get(MemberReassessmentProcessor)
                    status = await processor.process_next()

                if status is not None:
                    break

                result.empty_polls += 1
                await asyncio.sleep(0.01)

        assert status is ReassessmentJobStatus.COMPLETED
        end = perf_counter()
        result.completed.append((end - poll) * 1000)
        result.latencies.append((end - start) * 1000)


async def _read(reader: BacklogReader) -> None:
    snapshot = await reader.read()
    assert len(snapshot.queues) == 2
    assert all(queue.delayed == 100_000 for queue in snapshot.queues)


async def _round(
    app: AsyncContainer,
    readers: list[BacklogReader],
    result: Measurements,
    caplog: pytest.LogCaptureFixture,
) -> None:
    metrics = (await app.get(ReviewMetrics)).queues["reassessment"]
    previous = metrics.optimistic_retries
    offset = len(caplog.records)

    async with asyncio.TaskGroup() as group:
        start = perf_counter()
        workers = [group.create_task(_process(app, result)) for _ in range(WORKERS)]

        for reader in readers:
            group.create_task(_read(reader))

        await asyncio.gather(*workers)
        result.elapsed += perf_counter() - start

    result.optimistic_retries += metrics.optimistic_retries - previous
    result.serialization_retries += sum(
        record.name == retry.__name__ and getattr(record, "sqlstate", None) == "40001"
        for record in caplog.records[offset:]
    )


async def _verify(engine: AsyncEngine, expected: set[UUID]) -> None:
    jobs = MemberReassessmentJobModel
    async with engine.connect() as connection:
        completed = await connection.scalars(
            select(jobs.result_event_id).where(
                jobs.status == ReassessmentJobStatus.COMPLETED, jobs.attempts == 1
            )
        )
        assert len(expected) == TOTAL
        assert set(completed) == expected

        for event_type in (
            MemberFactTimeRevokedDomainEvent,
            MemberReassessmentOpenedDomainEvent,
        ):
            assert (
                await connection.scalar(
                    select(func.count())
                    .select_from(DomainEventModel)
                    .where(DomainEventModel.event_type == event_type.event_name)
                )
                == TOTAL
            )

        assert (
            await connection.scalar(
                select(func.count()).select_from(OutboxMessageModel)
            )
            == TOTAL * 2
        )


@pytest.mark.usefixtures("queue_request")
async def test_worker_with_concurrent_snapshots(
    migration_engine: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    await seed_backlog_events(migration_engine)
    await add_backlog_jobs(migration_engine, 0, 100, completed=False, delayed=True)

    results = [Measurements() for _ in range(3)]
    async with AsyncExitStack() as stack:
        app = await stack.enter_async_context(create_container())
        readers: list[BacklogReader] = []

        for _ in range(2):
            engine = create_async_engine(
                migration_engine.url, pool_pre_ping=True, pool_size=1, max_overflow=0
            )
            stack.push_async_callback(engine.dispose)
            readers.append(BacklogReader(_engine=engine))

        expected: set[UUID] = set()
        for start in range(0, TOTAL, 6):
            expected.update(
                await asyncio.gather(
                    *(_prepare(app, i) for i in range(start, min(start + 6, TOTAL)))
                )
            )

        with caplog.at_level(logging.WARNING, logger=retry.__name__):
            for _ in range(WARMUP):
                for count in range(3):
                    await _round(app, readers[:count], Measurements(), caplog)

            for order in ORDERS:
                for count in order:
                    await _round(app, readers[:count], results[count], caplog)

        metrics = (await app.get(ReviewMetrics)).queues["reassessment"]
        assert metrics.processing_failures == metrics.resolution_failures == 0

    await _verify(migration_engine, expected)

    for count, result in enumerate(results):
        samples = sorted(result.latencies)
        assert len(samples) == WORKERS * JOBS_PER_WORKER * len(ORDERS)
        p95 = ceil(len(samples) * 0.95) - 1
        print(
            f"workers={WORKERS} readers={count} jobs={len(samples)} "
            f"jobs/s={len(samples) / result.elapsed:.2f} "
            f"empty_polls={result.empty_polls} "
            f"repoll_ms_per_job={(sum(samples) - sum(result.completed)) / len(samples):.2f} "
            f"completed_p95_ms={sorted(result.completed)[p95]:.2f} "
            f"p50_ms={median(samples):.2f} "
            f"p95_ms={samples[p95]:.2f} "
            f"serialization_retries={result.serialization_retries} "
            f"optimistic_retries={result.optimistic_retries}",
            flush=True,
        )


@pytest.mark.usefixtures("queue_request")
async def test_batch_skips_locked_head(
    migration_engine: AsyncEngine, config_path: Path
) -> None:
    await seed_backlog_events(migration_engine)
    await add_backlog_jobs(migration_engine, 0, 100, completed=False, delayed=True)

    with config_path.open("a") as config:
        config.write("""
[worker]
batch_size = 100
batch_timeout_seconds = 10
signal_max_age_seconds = 30
shutdown_timeout_seconds = 30
""")

    async with create_container(ReviewProvider()) as app:
        prepared = [await _prepare(app, i) for i in range(10)]
        batch = await app.get(ReviewBatch)
        jobs = MemberReassessmentJobModel

        async with AsyncSession(migration_engine) as session, session.begin():
            locked = await session.scalar(
                select(jobs)
                .where(jobs.result_event_id == prepared[0])
                .with_for_update()
            )
            assert locked is not None

            await batch.run(MemberReassessmentProcessor, datetime.now(UTC).isoformat())

            async with migration_engine.connect() as connection:
                completed = await connection.scalars(
                    select(jobs.result_event_id).where(
                        jobs.status == ReassessmentJobStatus.COMPLETED,
                        jobs.attempts == 1,
                    )
                )
                assert set(completed) == set(prepared[1:])

        await batch.run(MemberReassessmentProcessor, datetime.now(UTC).isoformat())

        metrics = (await app.get(ReviewMetrics)).queues["reassessment"]
        assert metrics.outcomes == {ReassessmentJobStatus.COMPLETED: 10}
        assert metrics.processing_failures == 0
