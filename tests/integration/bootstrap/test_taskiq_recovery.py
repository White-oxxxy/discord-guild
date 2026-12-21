import asyncio
import multiprocessing
from builtins import anext
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from taskiq.receiver import Receiver

from src.bootstrap.taskiq.scheduler import create_scheduler
from src.bootstrap.taskiq.worker import create_worker
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.adapters.transactional_manager.adapter import (
    SQLAlchemyTransactionalManagerAdapter,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.outbox import OutboxMessageModel
from tests.fixtures.kafka import configure_processes


def run_worker(stage: str, marker: Path) -> None:
    asyncio.run(pause_worker(stage, marker))


async def pause_worker(stage: str, marker: Path) -> None:
    async def pause() -> None:
        marker.touch()
        await asyncio.Event().wait()

    begin = SQLAlchemyTransactionalManagerAdapter.transaction

    @asynccontextmanager
    async def transaction(
        manager: SQLAlchemyTransactionalManagerAdapter,
    ) -> AsyncIterator[None]:
        async with begin(manager):
            yield
            await manager.flush()
            await pause()

    worker = create_worker()
    await worker.startup()
    receiver = Receiver(worker, max_async_tasks=1)
    message = await anext(worker.listen())

    if stage == "before_sql":
        await pause()

    if stage == "before_commit":
        with patch.object(
            SQLAlchemyTransactionalManagerAdapter, "transaction", transaction
        ):
            await receiver.callback(message, raise_err=True)
    else:
        await receiver.callback(message, raise_err=True)
        await pause()


async def kill_after_commit_of_offset(
    offsets: AIOKafkaConsumer,
    partition: TopicPartition,
    stage: str,
    marker: Path,
) -> None:
    child = multiprocessing.get_context("spawn").Process(
        target=run_worker, args=(stage, marker)
    )

    child.start()

    try:
        while not marker.exists() or await offsets.committed(partition) != 1:
            assert child.is_alive()
            await asyncio.sleep(0.1)

    finally:
        if child.is_alive():
            child.kill()
        await asyncio.to_thread(child.join, 5)
        assert not child.is_alive()
        child.close()


async def snapshot(session: AsyncSession) -> tuple[set[UUID], set[UUID]]:
    async with session.begin():
        events = await session.scalars(select(DomainEventModel.event_id))
        messages = await session.scalars(select(OutboxMessageModel.event_id))
        return set(events), set(messages)


pytestmark = pytest.mark.parametrize(
    "stage", ["before_sql", "before_commit", "after_commit"]
)


@pytest.mark.usefixtures("reassessment")
async def test_recover_reassessment_after_killed_worker(
    signal_settings: TaskiqKafkaSettings,
    config_path: Path,
    queue_request: AsyncContainer,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
) -> None:
    await recover(
        signal_settings, config_path, queue_request, monkeypatch, stage, "reassessment"
    )


@pytest.mark.usefixtures("ready_confirmation")
async def test_recover_reevaluation_after_killed_worker(
    signal_settings: TaskiqKafkaSettings,
    config_path: Path,
    queue_request: AsyncContainer,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
) -> None:
    await recover(
        signal_settings, config_path, queue_request, monkeypatch, stage, "reevaluation"
    )


async def recover(
    signal_settings: TaskiqKafkaSettings,
    config_path: Path,
    queue_request: AsyncContainer,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    queue: str,
) -> None:
    configure_processes(config_path, signal_settings, monkeypatch, 10)
    session = await queue_request.get(AsyncSession)
    before = await snapshot(session)
    assert len(before[1]) == (1 if queue == "reassessment" else 2)

    with (
        patch("src.bootstrap.taskiq.scheduler.configure_logging"),
        patch("src.bootstrap.taskiq.worker.configure_logging"),
    ):
        scheduler = create_scheduler()
        replacement = create_worker()

    source = scheduler.sources[0]
    offsets = AIOKafkaConsumer(
        bootstrap_servers=signal_settings.bootstrap_servers[0],
        group_id=signal_settings.group_id,
    )
    try:
        async with asyncio.timeout(45):
            await source.startup()
            await scheduler.startup()
            await offsets.start()
            schedules = await source.get_schedules()
            task = next(s for s in schedules if s.task_name == f"guild.{queue}")
            partition = TopicPartition(task.labels["kafka_topic"], 0)
            await scheduler.on_ready(source, task)
            await kill_after_commit_of_offset(
                offsets, partition, stage, config_path.with_name("paused")
            )

            interrupted = await snapshot(session)
            if stage == "after_commit":
                assert len(interrupted[1]) == len(before[1]) + 1
            else:
                assert interrupted == before

            with patch(
                "src.presentation.taskiq.middlewares.timestamp.datetime"
            ) as clock:
                clock.now.return_value = datetime.now(UTC) - timedelta(hours=1)
                for _ in range(8):
                    await scheduler.on_ready(source, task)

            await scheduler.shutdown()
            await source.shutdown()

            await replacement.startup()
            receiver = Receiver(replacement, max_async_tasks=1)
            messages = replacement.listen()

            for _ in range(8):
                await receiver.callback(await anext(messages), raise_err=True)

            assert await snapshot(session) == interrupted

            with patch("src.bootstrap.taskiq.scheduler.configure_logging"):
                scheduler = create_scheduler()

            source = scheduler.sources[0]
            await source.startup()
            await scheduler.startup()
            schedules = await source.get_schedules()
            task = next(s for s in schedules if s.task_name == f"guild.{queue}")

            with patch.object(scheduler.broker, "kick") as send:
                await scheduler.on_ready(source, task)
                signal = send.call_args.args[0]

            await scheduler.broker.kick(signal)
            await receiver.callback(await anext(messages), raise_err=True)
            recovered = await snapshot(session)
            assert len(recovered[1]) == len(before[1]) + 1

            if stage == "after_commit":
                assert recovered == interrupted

            await scheduler.broker.kick(signal)
            await receiver.callback(await anext(messages), raise_err=True)
            assert await snapshot(session) == recovered

            model = (
                MemberReassessmentJobModel
                if queue == "reassessment"
                else MemberReevaluationJobModel
            )
            async with session.begin():
                jobs = list(await session.scalars(select(model)))
                assert len(jobs) == (1 if queue == "reassessment" else 2)
                assert all(
                    job.status is ReassessmentJobStatus.COMPLETED and job.attempts == 1
                    for job in jobs
                )

    finally:
        await replacement.shutdown()
        await offsets.stop()
        await scheduler.shutdown()
        await source.shutdown()
