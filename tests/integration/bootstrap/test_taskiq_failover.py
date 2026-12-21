import asyncio
from builtins import anext
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from unittest.mock import patch

import pytest
from aiokafka import TopicPartition
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from taskiq import TaskiqScheduler
from taskiq.receiver import Receiver
from taskiq.scheduler.scheduled_task import ScheduledTask

from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.application.command.member.reassess_member_reconciliation.handler import (
    ReassessMemberReconciliationCommandHandler,
)
from src.bootstrap.taskiq.scheduler import create_scheduler
from src.bootstrap.taskiq.worker import create_worker
from src.infra.adapters.circuit_breaker.breaker import CircuitBreaker
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.event_store.metrics import ReviewMetrics
from src.infra.adapters.event_store.processor import MemberReassessmentProcessor
from src.infra.adapters.taskiq.broker import TaskiqKafkaBroker
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.outbox import OutboxMessageModel
from tests.fixtures.kafka import configure_processes
from tests.fixtures.metrics import read_metrics
from tests.fixtures.network import ConnectionCut

type Runtime = tuple[TaskiqScheduler, ScheduledTask, TaskiqKafkaBroker]


@pytest.fixture
async def runtime(
    reassessment: ReassessMemberReconciliationCommand,
    config_path: Path,
    signal_settings: TaskiqKafkaSettings,
    monkeypatch: pytest.MonkeyPatch,
    unused_tcp_port: int,
) -> AsyncIterator[Runtime]:
    configure_processes(
        config_path, signal_settings, monkeypatch, 10, metrics_port=unused_tcp_port
    )
    with (
        patch("src.bootstrap.taskiq.scheduler.configure_logging"),
        patch("src.bootstrap.taskiq.worker.configure_logging"),
    ):
        scheduler = create_scheduler()
        worker = create_worker()

    source = scheduler.sources[0]
    await source.startup()

    try:
        schedules = await source.get_schedules()
        task = next(
            item for item in schedules if item.task_name == "guild.reassessment"
        )
        yield scheduler, task, worker
    finally:
        await worker.shutdown()
        await scheduler.shutdown()
        await source.shutdown()


async def check_jobs(
    session: AsyncSession, task: ScheduledTask, *, completed: bool
) -> None:
    reassessment = task.task_name == "guild.reassessment"
    model = MemberReassessmentJobModel if reassessment else MemberReevaluationJobModel
    expected = 1 if reassessment else 2
    status = (
        ReassessmentJobStatus.COMPLETED if completed else ReassessmentJobStatus.PENDING
    )

    async with session.begin():
        jobs = list(
            await session.scalars(
                select(model).execution_options(populate_existing=True)
            )
        )
        messages = list(await session.scalars(select(OutboxMessageModel.event_id)))

        assert len(jobs) == expected
        assert all(
            job.status is status and job.attempts == int(completed) for job in jobs
        )
        assert len(messages) == expected + int(completed)


@pytest.fixture(params=["kafka", "cockroach"])
def outage(
    request: pytest.FixtureRequest,
    signal_settings: TaskiqKafkaSettings,
    migration_engine: AsyncEngine,
) -> tuple[str, int]:
    if request.param == "kafka":
        return "kafka", int(signal_settings.bootstrap_servers[0].rsplit(":", 1)[1])

    port = migration_engine.url.port
    assert port is not None
    return "cockroach", port


async def test_reassessment_reconnects(
    runtime: Runtime,
    queue_request: AsyncContainer,
    outage: tuple[str, int],
    unused_tcp_port: int,
) -> None:
    await reconnect(runtime, queue_request, outage, unused_tcp_port)


@pytest.mark.usefixtures("ready_confirmation")
async def test_reevaluation_reconnects(
    runtime: Runtime,
    queue_request: AsyncContainer,
    outage: tuple[str, int],
    unused_tcp_port: int,
) -> None:
    scheduler, _, worker = runtime
    schedules = await scheduler.sources[0].get_schedules()
    task = next(item for item in schedules if item.task_name == "guild.reevaluation")

    await reconnect((scheduler, task, worker), queue_request, outage, unused_tcp_port)


async def reconnect(
    runtime: Runtime,
    queue_request: AsyncContainer,
    outage: tuple[str, int],
    unused_tcp_port: int,
) -> None:
    scheduler, task, worker = runtime
    session = await queue_request.get(AsyncSession)
    dependency, port = outage
    cut = ConnectionCut(port)
    receiver = Receiver(worker, max_async_tasks=1)
    source = scheduler.sources[0]

    async with asyncio.timeout(35):
        with patch.object(asyncio.get_running_loop(), "create_connection", cut.open):
            await scheduler.startup()
            await worker.startup()
            messages = worker.listen()

            if dependency == "cockroach":
                app: AsyncContainer = worker.state.container
                async with app() as request:
                    warm = await request.get(AsyncSession)
                    await warm.scalar(select(1))

            cut.disconnect()
            try:
                async with asyncio.TaskGroup() as group:
                    send = group.create_task(scheduler.on_ready(source, task))

                    if dependency == "cockroach":
                        await receiver.callback(await anext(messages))

                    await cut.refused.wait()
                    report = await asyncio.to_thread(read_metrics, unused_tcp_port)
                    assert "discord_guild_review_signals_received_total" in report
                    if dependency == "kafka":
                        assert not send.done()

                    cut.offline = False
            finally:
                cut.offline = False

            await check_jobs(session, task, completed=False)

            if dependency == "kafka":
                await receiver.callback(await anext(messages))
                await check_jobs(session, task, completed=True)

            await scheduler.on_ready(source, task)
            await receiver.callback(await anext(messages))
            await check_jobs(session, task, completed=True)


async def test_partition_changes_owner_during_transaction(
    runtime: Runtime,
    signal_settings: TaskiqKafkaSettings,
    queue_request: AsyncContainer,
    config_path: Path,
    unused_tcp_port: int,
    unused_tcp_port_factory: Callable[[], int],
) -> None:
    scheduler, task, first = runtime
    config_path.write_text(
        config_path.read_text().replace(
            f"port = {unused_tcp_port}", f"port = {unused_tcp_port_factory()}"
        )
    )
    session = await queue_request.get(AsyncSession)
    with patch("src.bootstrap.taskiq.worker.configure_logging"):
        second = create_worker()

    entered = asyncio.Event()
    release = asyncio.Event()
    handle = ReassessMemberReconciliationCommandHandler.handle

    async def pause(
        handler: ReassessMemberReconciliationCommandHandler,
        command: ReassessMemberReconciliationCommand,
    ) -> None:
        await handle(handler, command)
        entered.set()
        await release.wait()

    results: list[ReassessmentJobStatus | None] = []
    process = MemberReassessmentProcessor.process_next

    async def record(
        processor: MemberReassessmentProcessor,
    ) -> ReassessmentJobStatus | None:
        status = await process(processor)
        results.append(status)
        return status

    try:
        async with asyncio.timeout(35), asyncio.TaskGroup() as group:
            await scheduler.startup()
            await first.startup()
            source = scheduler.sources[0]
            await scheduler.on_ready(source, task)
            message = await anext(first.listen())
            receiver = Receiver(first, max_async_tasks=1)

            with patch.object(
                ReassessMemberReconciliationCommandHandler, "handle", pause
            ):
                active = group.create_task(receiver.callback(message))
                await entered.wait()

            consumer = first._consumer
            assert consumer is not None
            partition = TopicPartition(signal_settings.reassessment_topic, 0)
            while await consumer.committed(partition) != 1:
                await asyncio.sleep(0.05)

            await second.startup()
            consumer.subscribe(topics=[signal_settings.reevaluation_topic])
            owner = second._consumer
            assert owner is not None

            while (
                partition not in owner.assignment()
                or partition in consumer.assignment()
            ):
                await asyncio.sleep(0.05)

            other = Receiver(second, max_async_tasks=1)
            messages = second.listen()
            await scheduler.on_ready(source, task)
            with patch.object(MemberReassessmentProcessor, "process_next", record):
                await other.callback(await anext(messages))

            assert results == [None]
            assert not active.done()

            release.set()
            await active
            await check_jobs(session, task, completed=True)

            await scheduler.on_ready(source, task)
            await other.callback(await anext(messages))
            await check_jobs(session, task, completed=True)
    finally:
        release.set()
        await second.shutdown()


async def test_worker_pauses_both_queues_during_database_outage(
    runtime: Runtime,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    unused_tcp_port: int,
) -> None:
    scheduler, task, worker = runtime
    source = scheduler.sources[0]
    schedules = await source.get_schedules()
    other = next(item for item in schedules if item.task_name == "guild.reevaluation")
    receiver = Receiver(worker, max_async_tasks=1)
    app: AsyncContainer = worker.state.container
    breaker = await app.get(CircuitBreaker)
    metrics = await app.get(ReviewMetrics)
    first = metrics.queues["reassessment"]
    second = metrics.queues["reevaluation"]
    session = await queue_request.get(AsyncSession)
    port = migration_engine.url.port
    assert port is not None
    cut = ConnectionCut(port)

    async with asyncio.timeout(35):
        await scheduler.startup()
        await worker.startup()
        messages = worker.listen()

        async def signal(schedule: ScheduledTask) -> None:
            await scheduler.on_ready(source, schedule)
            await receiver.callback(await anext(messages))

        with (
            patch.object(asyncio.get_running_loop(), "create_connection", cut.open),
            patch(
                "src.infra.adapters.circuit_breaker.breaker.monotonic", return_value=0
            ) as clock,
        ):
            cut.offline = True

            for index in range(breaker.settings.failure_threshold):
                cut.refused.clear()
                await signal(task if index % 2 == 0 else other)
                assert cut.refused.is_set()

            assert breaker.state is CircuitState.OPEN
            report = await asyncio.to_thread(read_metrics, unused_tcp_port)
            assert (
                'discord_guild_circuit_breaker_state{dependency="cockroachdb",state="open"} 1.0'
                in report
            )
            cut.refused.clear()
            await signal(other)
            await signal(task)
            assert not cut.refused.is_set()

            clock.return_value = breaker.settings.max_delay_seconds
            await signal(other)
            assert cut.refused.is_set()
            assert breaker.state is CircuitState.OPEN

            cut.offline = False
            await signal(task)
            assert not cut.transports
            assert first.processing_failures == second.processing_failures == 2
            assert first.signals_skipped["circuit_open"] == 2
            assert second.signals_skipped["circuit_open"] == 1
            assert first.last_successful_poll_timestamp is None
            assert second.last_successful_poll_timestamp is None

            await check_jobs(session, task, completed=False)
            clock.return_value += breaker.settings.max_delay_seconds
            await signal(task)
            assert breaker.state is CircuitState.CLOSED
            report = await asyncio.to_thread(read_metrics, unused_tcp_port)
            assert (
                'discord_guild_circuit_breaker_state{dependency="cockroachdb",state="closed"} 1.0'
                in report
            )
            assert await app.get(CircuitBreaker) is breaker
            await check_jobs(session, task, completed=True)
            assert first.last_successful_poll_timestamp is not None
            assert first.outcomes[ReassessmentJobStatus.COMPLETED] == 1
            assert first.polls_without_job == 1
            assert second.last_successful_poll_timestamp is None
