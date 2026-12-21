import asyncio
import signal
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.application.command.member.reassess_member_reconciliation.handler import (
    ReassessMemberReconciliationCommandHandler,
)
from src.bootstrap.taskiq.receiver import ReviewReceiver
from src.bootstrap.taskiq.scheduler import create_scheduler
from src.bootstrap.taskiq.worker import create_worker
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.outbox import OutboxMessageModel
from tests.fixtures.kafka import configure_processes
from tests.fixtures.metrics import read_metrics


@pytest.mark.parametrize("timeout", [False, True])
async def test_worker_stops_during_transaction(
    signal_settings: TaskiqKafkaSettings,
    config_path: Path,
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
    monkeypatch: pytest.MonkeyPatch,
    timeout: bool,
) -> None:
    configure_processes(config_path, signal_settings, monkeypatch, 1 if timeout else 10)

    with (
        patch("src.bootstrap.taskiq.scheduler.configure_logging"),
        patch("src.bootstrap.taskiq.worker.configure_logging"),
    ):
        scheduler = create_scheduler()
        worker = create_worker()

    source = scheduler.sources[0]
    receiver = ReviewReceiver(worker, max_async_tasks=1)
    finish = asyncio.Event()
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

    session = await queue_request.get(AsyncSession)
    async with session.begin():
        before = list(await session.scalars(select(OutboxMessageModel)))

    await source.startup()
    await scheduler.startup()
    listener = asyncio.create_task(receiver.listen(finish))

    try:
        with patch.object(ReassessMemberReconciliationCommandHandler, "handle", pause):
            async with asyncio.timeout(30):
                schedules = await source.get_schedules()
                task = next(s for s in schedules if s.task_name == "guild.reassessment")

                while not entered.is_set():
                    await scheduler.on_ready(source, task)
                    await asyncio.wait({listener}, timeout=0.2)

                    if listener.done():
                        await listener
                        pytest.fail("Worker exited during delivery")

                finish.set()

                if not timeout:
                    await asyncio.sleep(0.1)
                    assert not listener.done()
                    release.set()

                await listener

        async with session.begin():
            job = await session.get(
                MemberReassessmentJobModel,
                (reassessment.result_event_id, reassessment.trigger_event_id),
            )
            assert job is not None
            after = list(await session.scalars(select(OutboxMessageModel)))

            if timeout:
                assert job.status is ReassessmentJobStatus.PENDING
                assert job.attempts == 0
                assert len(after) == len(before)
            else:
                assert job.status is ReassessmentJobStatus.COMPLETED
                assert job.attempts == 1
                assert len(after) > len(before)

    finally:
        finish.set()
        release.set()
        await asyncio.gather(listener, return_exceptions=True)
        await worker.shutdown()
        await scheduler.shutdown()
        await source.shutdown()


async def test_cli_processes(
    signal_settings: TaskiqKafkaSettings,
    config_path: Path,
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
    monkeypatch: pytest.MonkeyPatch,
    unused_tcp_port: int,
) -> None:
    configure_processes(
        config_path, signal_settings, monkeypatch, 10, metrics_port=unused_tcp_port
    )
    session = await queue_request.get(AsyncSession)
    key = (reassessment.result_event_id, reassessment.trigger_event_id)
    command = (sys.executable, "-m", "taskiq")
    worker = await asyncio.create_subprocess_exec(
        *command,
        "worker",
        "src.bootstrap.taskiq.worker:create_worker",
        "--receiver",
        "src.bootstrap.taskiq.receiver:ReviewReceiver",
        "--workers",
        "1",
        "--max-async-tasks",
        "1",
        "--max-prefetch",
        "0",
    )

    try:
        async with asyncio.timeout(20):
            while True:
                assert worker.returncode is None

                try:
                    report = await asyncio.to_thread(read_metrics, unused_tcp_port)
                    break
                except ConnectionRefusedError:
                    await asyncio.sleep(0.1)

        assert (
            'discord_guild_review_signals_received_total{queue="reassessment"} 0.0'
            in report
        )

        scheduler = await asyncio.create_subprocess_exec(
            *command, "scheduler", "src.bootstrap.taskiq.scheduler:create_scheduler"
        )

        try:
            async with asyncio.timeout(30):
                while True:
                    assert worker.returncode is None
                    assert scheduler.returncode is None

                    async with session.begin():
                        job = await session.get(
                            MemberReassessmentJobModel, key, populate_existing=True
                        )
                        assert job is not None

                        if job.status is ReassessmentJobStatus.COMPLETED:
                            assert job.attempts == 1
                            report = await asyncio.to_thread(
                                read_metrics, unused_tcp_port
                            )
                            if (
                                'discord_guild_review_outcomes_total{queue="reassessment",status="completed"} 1.0'
                                in report
                            ):
                                break

                    await asyncio.sleep(0.25)

        finally:
            if scheduler.returncode is None:
                scheduler.send_signal(signal.SIGINT)
            await asyncio.wait_for(scheduler.wait(), 15)

    finally:
        if worker.returncode is None:
            worker.terminate()
        await asyncio.wait_for(worker.wait(), 15)

    assert worker.returncode == 0
    assert scheduler.returncode == 0

    with pytest.raises(ConnectionRefusedError):
        await asyncio.to_thread(read_metrics, unused_tcp_port)
