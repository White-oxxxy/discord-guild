import asyncio
from builtins import anext
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from tests.fixtures.kafka import configure_processes
from tests.fixtures.member_reassessment import prepare_reassessment
from tests.fixtures.network import ConnectionCut
from tests.ioc.database import engine_provider


@pytest.mark.usefixtures("queue_request")
async def test_writer_stops_during_kafka_outage(
    config_path: Path,
    signal_settings: TaskiqKafkaSettings,
    migration_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    configure_processes(config_path, signal_settings, monkeypatch, 5)

    with config_path.open("a") as config:
        config.write("[sender]\ninterval_ms = 10\nshutdown_timeout_seconds = 1\n")

    cut = ConnectionCut(int(signal_settings.bootstrap_servers[0].rsplit(":", 1)[1]))
    worker = TaskiqKafkaBrokerFactory(
        _settings=replace(signal_settings, auto_offset_reset="earliest")
    ).create()
    worker.is_worker_process = True
    loop = asyncio.get_running_loop()

    try:
        async with asyncio.timeout(30):
            await worker.startup()
            messages = worker.listen()

            with patch.object(loop, "create_connection", cut.open):
                async with create_container(
                    engine_provider(migration_engine), process="commands"
                ) as app:
                    async with app() as request:
                        await prepare_reassessment(request, "11")

                    message = worker.formatter.loads(await anext(messages))
                    assert message.task_name == "guild.reassessment"

                    cut.disconnect()

                    async with app() as request:
                        await prepare_reassessment(request, "12")

                    await cut.refused.wait()
                    await asyncio.sleep(1.2)
                    start = loop.time()

                assert loop.time() - start < 2
                assert "Failed to close review signal producer" in caplog.text
                await asyncio.sleep(0.1)
                remaining = [
                    repr(task.get_coro())
                    for task in asyncio.all_tasks()
                    if "Sender." in repr(task.get_coro())
                    or "MessageAccumulator.close" in repr(task.get_coro())
                ]
                assert not remaining
    finally:
        await worker.shutdown()
