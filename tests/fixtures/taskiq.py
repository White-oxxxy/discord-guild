import asyncio
import signal
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from tests.fixtures.metrics import read_metrics


@asynccontextmanager
async def taskiq_processes(
    port: int, receiver: str = "src.bootstrap.taskiq.receiver:ReviewReceiver"
) -> AsyncIterator[tuple[asyncio.subprocess.Process, asyncio.subprocess.Process]]:
    command = (sys.executable, "-m", "taskiq")
    worker = await asyncio.create_subprocess_exec(
        *command,
        "worker",
        "src.bootstrap.taskiq.worker:create_worker",
        "--receiver",
        receiver,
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
                    report = await asyncio.to_thread(read_metrics, port)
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
            yield worker, scheduler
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
