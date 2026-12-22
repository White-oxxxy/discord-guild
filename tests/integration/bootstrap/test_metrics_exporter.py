import asyncio
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.metrics.factory import MetricsServer
from src.infra.adapters.metrics.sampler import BacklogSampler
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    ReassessmentJobStatus,
)
from tests.factories.backlog import seed_delayed_inbox
from tests.fixtures.metrics import read_metrics
from tests.fixtures.network import ConnectionCut


def measured_at(payload: str, timestamp: str) -> float:
    return float(payload.split("\n" + timestamp)[1].splitlines()[0])


async def wait_for_count(
    process: asyncio.subprocess.Process, port: int, count: int
) -> str:
    async with asyncio.timeout(20):
        while process.returncode is None:
            try:
                report = await asyncio.to_thread(read_metrics, port)
            except ConnectionRefusedError:
                report = ""

            if (
                f'discord_guild_review_jobs{{queue="reassessment",state="ready"}} {count}.0'
                in report
            ):
                return report

            await asyncio.sleep(0.1)

    pytest.fail(f"Exporter exited with {process.returncode}")


@pytest.mark.usefixtures("reassessment")
async def test_exporter_without_kafka(
    queue_request: AsyncContainer,
    config_path: Path,
    unused_tcp_port: int,
) -> None:
    config_path.write_text(
        config_path.read_text()
        + f"""
[logging]
[exporter]
port = {unused_tcp_port}
backlog_interval_seconds = 0.1
"""
    )
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "src.bootstrap.metrics_exporter"
    )

    try:
        report = await wait_for_count(process, unused_tcp_port, 1)
        async with asyncio.timeout(5):
            while (
                "discord_guild_inbox_backlog_snapshot_timestamp_seconds " not in report
            ):
                await asyncio.sleep(0.05)
                report = await asyncio.to_thread(read_metrics, unused_tcp_port)

        assert "discord_guild_inbox_oldest_ready_age_seconds{" not in report
        assert "discord_guild_review_oldest_ready_age_seconds" in report
        assert "discord_guild_review_backlog_snapshot_timestamp_seconds" in report
        assert "discord_guild_review_signals_received" not in report
        assert "circuit_breaker" not in report

        engine = await queue_request.get(AsyncEngine)
        await seed_delayed_inbox(engine, 1)

        async with engine.begin() as connection:
            await connection.execute(
                update(InboxDeliveryModel).values(next_attempt_at=None)
            )
            await connection.execute(
                update(MemberReassessmentJobModel).values(
                    status=ReassessmentJobStatus.MANUAL
                )
            )

        report = await wait_for_count(process, unused_tcp_port, 0)
        age = 'discord_guild_inbox_oldest_ready_age_seconds{subscription="command"}'

        async with asyncio.timeout(5):
            while age not in report:
                await asyncio.sleep(0.05)
                report = await asyncio.to_thread(read_metrics, unused_tcp_port)

        assert (
            'discord_guild_review_jobs{queue="reassessment",state="manual"} 1.0'
            in report
        )
        assert "discord_guild_review_oldest_ready_age_seconds{" not in report

    finally:
        if process.returncode is None:
            process.terminate()
            try:
                await asyncio.wait_for(process.wait(), timeout=10)
            except TimeoutError:
                process.kill()
                await process.wait()
                raise

    assert process.returncode == 0
    with pytest.raises(ConnectionRefusedError):
        await asyncio.to_thread(read_metrics, unused_tcp_port)


@pytest.mark.usefixtures("reassessment")
async def test_exporter_keeps_snapshot_across_database_outage(
    queue_request: AsyncContainer,
    config_path: Path,
    unused_tcp_port: int,
) -> None:
    config_path.write_text(
        config_path.read_text()
        + f"""
[logging]
[exporter]
port = {unused_tcp_port}
backlog_interval_seconds = 0.1
backlog_timeout_seconds = 1.0
"""
    )
    engine = await queue_request.get(AsyncEngine)
    cut = ConnectionCut(engine.url.port or 26257)

    async def report() -> str:
        return await asyncio.to_thread(read_metrics, unused_tcp_port)

    async with (
        asyncio.timeout(20),
        engine.connect() as control,
        create_container(process="exporter") as app,
    ):
        sampler = await app.get(BacklogSampler)
        await app.get(MetricsServer)

        with patch.object(asyncio.get_running_loop(), "create_connection", cut.open):
            cut.offline = True
            task = asyncio.create_task(sampler.run())

            try:
                await cut.refused.wait()
                assert "discord_guild_review_jobs" not in await report()

                cut.offline = False
                while (
                    "discord_guild_inbox_backlog_snapshot_timestamp_seconds "
                    not in await report()
                ):
                    await asyncio.sleep(0.05)

                cut.disconnect()
                cut.refused.clear()
                await cut.refused.wait()
                before = await report()
                assert (
                    'discord_guild_review_jobs{queue="reassessment",state="ready"} 1.0'
                    in before
                )

                async with control.begin():
                    await control.execute(
                        update(MemberReassessmentJobModel).values(
                            status=ReassessmentJobStatus.FAILED
                        )
                    )

                for _ in range(5):
                    cut.refused.clear()
                    await cut.refused.wait()
                    assert await report() == before

                cut.offline = False
                while (
                    'discord_guild_review_jobs{queue="reassessment",state="failed"} 1.0'
                    not in (after := await report())
                ):
                    await asyncio.sleep(0.05)

                for name in ("review", "inbox"):
                    timestamp = (
                        f"discord_guild_{name}_backlog_snapshot_timestamp_seconds "
                    )

                    while measured_at(after, timestamp) <= measured_at(
                        before, timestamp
                    ):
                        await asyncio.sleep(0.05)
                        after = await report()

                assert "discord_guild_review_oldest_ready_age_seconds{" not in after
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
