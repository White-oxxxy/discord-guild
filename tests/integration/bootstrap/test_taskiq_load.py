import asyncio
import os
from collections import Counter
from contextlib import AsyncExitStack
from dataclasses import dataclass, replace
from math import ceil
from pathlib import Path
from time import perf_counter
from typing import override
from unittest.mock import patch
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.ioc.container import create_container
from src.bootstrap.taskiq.receiver import ReviewReceiver
from src.bootstrap.taskiq.scheduler import create_scheduler
from src.domain.event.base import DomainEvent
from src.infra.adapters.event_store.processor import MemberReassessmentProcessor
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    ReassessmentJobStatus,
)
from tests.fixtures.kafka import configure_processes
from tests.fixtures.member_reassessment import prepare_reassessment
from tests.fixtures.taskiq import taskiq_processes

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load-taskiq"
)

JOBS = 200


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Timing:
    signal: int
    start: float
    end: float


class TimedReceiver(ReviewReceiver):
    @override
    async def listen(self, finish_event: asyncio.Event) -> None:
        trace = Path(os.environ["GUILD_TIMING_FILE"])
        process = MemberReassessmentProcessor.process_next
        handle = MemberReassessmentProcessor._handle

        async def measure(
            processor: MemberReassessmentProcessor,
        ) -> ReassessmentJobStatus | None:
            starts: dict[UUID, float] = {}

            async def start(
                instance: MemberReassessmentProcessor, event: DomainEvent, trigger: UUID
            ) -> None:
                starts.setdefault(event.id, perf_counter())
                await handle(instance, event, trigger)

            with patch.object(MemberReassessmentProcessor, "_handle", start):
                status = await process(processor)
                end = perf_counter()

            signal = processor._metrics.queues["reassessment"].signals_received

            with trace.open("a") as output:
                if status is None:
                    print("empty", signal, end, end, file=output)
                else:
                    assert status == ReassessmentJobStatus.COMPLETED
                    (identity,) = starts
                    print(identity, signal, starts[identity], end, file=output)

            return status

        with patch.object(MemberReassessmentProcessor, "process_next", measure):
            await super().listen(finish_event)


async def _wait(
    trace: Path, count: int, processes: tuple[asyncio.subprocess.Process, ...]
) -> dict[str, Timing]:
    async with asyncio.timeout(60):
        while True:
            assert all(process.returncode is None for process in processes)
            timings: dict[str, Timing] = {}

            for line in trace.read_text().split("\n")[:-1]:
                key, signal, start, end = line.split()
                assert key == "empty" or key not in timings
                timings[key] = Timing(
                    signal=int(signal), start=float(start), end=float(end)
                )

            if "empty" in timings and len(timings) >= count + 1:
                return timings

            await asyncio.sleep(0.05)


async def _send_hints(pending: asyncio.Queue[bool]) -> int:
    with patch("src.bootstrap.taskiq.scheduler.configure_logging"):
        scheduler = create_scheduler()

    source = scheduler.sources[0]
    sent = 0

    async with AsyncExitStack() as stack:
        await source.startup()
        stack.push_async_callback(source.shutdown)
        await scheduler.startup()
        stack.push_async_callback(scheduler.shutdown)
        schedules = await source.get_schedules()
        task = next(
            item for item in schedules if item.task_name == "guild.reassessment"
        )

        while await pending.get():
            await scheduler.on_ready(source, task)
            sent += 1
            await asyncio.sleep(1)

    return sent


async def _enqueue(
    app: AsyncContainer, index: int, pending: asyncio.Queue[bool] | None = None
) -> tuple[str, float]:
    async with app() as request:
        command = await prepare_reassessment(request, str(1000 + index))
        committed = perf_counter()

        if pending is not None and not pending.full():
            pending.put_nowait(True)

        return str(command.result_event_id), committed


async def _burst(app: AsyncContainer, hints: bool) -> tuple[dict[str, float], int]:
    pending = asyncio.Queue[bool](maxsize=1) if hints else None
    enqueued: dict[str, float] = {}

    async with asyncio.TaskGroup() as group:
        sender = (
            group.create_task(_send_hints(pending)) if pending is not None else None
        )

        for offset in range(0, JOBS, 5):
            enqueued.update(
                await asyncio.gather(
                    *(_enqueue(app, i, pending) for i in range(offset, offset + 5))
                )
            )

        if pending is not None:
            await pending.put(False)

    return enqueued, sender.result() if sender is not None else 0


def _report(enqueued: dict[str, float], timings: dict[str, Timing]) -> None:
    batches = Counter(timings[key].signal for key in enqueued)
    first = min(timings[key].start for key in enqueued)
    last = max(timings[key].end for key in enqueued)
    total = last - min(enqueued.values())
    print(
        f"jobs={JOBS} batches={dict(batches)} drain_s={last - first:.3f} "
        f"enqueue_to_last_commit_s={total:.3f} jobs/s={JOBS / total:.2f}"
    )

    for label, delays in (
        ("start", [timings[k].start - t for k, t in enqueued.items()]),
        ("complete", [timings[k].end - t for k, t in enqueued.items()]),
        ("processing", [timings[k].end - timings[k].start for k in enqueued]),
    ):
        values = sorted(delays)
        assert values[0] >= 0
        print(
            label,
            *(
                f"p{p}_ms={values[ceil(JOBS * p / 100) - 1] * 1000:.2f}"
                for p in (50, 95, 99)
            ),
            flush=True,
        )


@pytest.mark.usefixtures("queue_request")
@pytest.mark.parametrize(
    ("interval", "batch_size", "hints"),
    [
        (10, 100, False),
        (1, 100, False),
        (10, 200, False),
        (10, 100, True),
        (10, 200, True),
    ],
)
async def test_taskiq_latency(
    signal_settings: TaskiqKafkaSettings,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unused_tcp_port: int,
    tmp_path: Path,
    interval: int,
    batch_size: int,
    hints: bool,
) -> None:
    trace = tmp_path / "timings"
    trace.touch()
    monkeypatch.setenv("GUILD_TIMING_FILE", str(trace))
    configure_processes(
        config_path,
        replace(signal_settings, auto_commit_interval_ms=5000),
        monkeypatch,
        30,
        metrics_port=unused_tcp_port,
        interval_seconds=interval,
        batch_size=batch_size,
        auto_offset_reset="latest",
    )
    receiver = "tests.integration.bootstrap.test_taskiq_load:TimedReceiver"
    job = MemberReassessmentJobModel

    async with create_container() as app, app() as request:
        session = await request.get(AsyncSession)
        locked, _ = await _enqueue(app, JOBS)

        async with AsyncExitStack() as stack:
            async with session.begin():
                row = await session.scalar(
                    select(job)
                    .where(job.result_event_id == UUID(locked))
                    .with_for_update()
                )
                assert row is not None
                processes = await stack.enter_async_context(
                    taskiq_processes(unused_tcp_port, receiver)
                )
                initial = await _wait(trace, 0, processes)
                assert set(initial) == {"empty"}

            released = perf_counter()
            result = (await _wait(trace, 1, processes))[locked]
            assert result.signal > initial["empty"].signal
            assert result.start >= released
            print(
                f"interval_s={interval} release_to_start_s={result.start - released:.3f} release_to_commit_s={result.end - released:.3f}",
                flush=True,
            )

            enqueued, sent = await _burst(app, hints)
            print(f"batch_size={batch_size} extra_signals={sent}", flush=True)
            assert (sent > 0) == hints
            assert len(enqueued) == JOBS
            timings = await _wait(trace, JOBS + 1, processes)
            assert set(timings) == {*enqueued, locked, "empty"}
            _report(enqueued, timings)

        async with session.begin():
            completed = await session.scalars(
                select(job.result_event_id).where(
                    job.status == ReassessmentJobStatus.COMPLETED, job.attempts == 1
                )
            )
            assert {str(key) for key in completed} == {*enqueued, locked}
