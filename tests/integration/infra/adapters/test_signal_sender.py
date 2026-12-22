import asyncio
from builtins import anext
from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.event_store.notifications import ReviewNotifications
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.sender import ReviewSignalSender
from src.infra.adapters.taskiq.settings import SignalSenderSettings, TaskiqKafkaSettings
from src.infra.db.models.member_reassessment import MemberReassessmentJobModel
from tests.fixtures.member_reassessment import prepare_reassessment
from tests.fixtures.network import ConnectionCut


@pytest.mark.parametrize("offline", [False, True])
async def test_committed_job_wakes_kafka_consumer(
    queue_request: AsyncContainer,
    signal_settings: TaskiqKafkaSettings,
    offline: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings = replace(signal_settings, auto_offset_reset="earliest")
    factory = TaskiqKafkaBrokerFactory(_settings=settings)
    worker = factory.create()
    worker.is_worker_process = True
    notifications = ReviewNotifications()
    session = await queue_request.get(AsyncSession)
    notifications.attach(session)
    sender = ReviewSignalSender(
        _broker=factory.create(),
        _kafka=settings,
        _notifications=notifications,
        _settings=SignalSenderSettings(interval_ms=1000, shutdown_timeout_seconds=5),
    )

    try:
        async with asyncio.timeout(30), asyncio.TaskGroup() as group:
            await worker.startup()
            messages = worker.listen()
            run = group.create_task(sender.run())
            if offline:
                cut = ConnectionCut(
                    int(settings.bootstrap_servers[0].rsplit(":", 1)[1])
                )
                cut.offline = True

                with patch.object(
                    asyncio.get_running_loop(), "create_connection", cut.open
                ):
                    job = await prepare_reassessment(queue_request, "12")
                    await cut.refused.wait()

                    while "Failed to send review signal" not in caplog.text:
                        await asyncio.sleep(0.01)

                    async with session.begin():
                        stored = await session.scalar(
                            select(MemberReassessmentJobModel)
                        )
                        assert stored is not None
                        assert stored.trigger_event_id == job.trigger_event_id

            before = datetime.now(UTC)
            await prepare_reassessment(queue_request, "11")

            first = worker.formatter.loads(await anext(messages))
            assert first.task_name == "guild.reassessment"
            assert first.labels["kafka_topic"] == settings.reassessment_topic
            assert (
                before
                <= datetime.fromisoformat(first.labels["created_at"])
                <= datetime.now(UTC)
            )

            notifications.ready["reevaluation"].set()
            second = worker.formatter.loads(await anext(messages))
            assert second.task_name == "guild.reevaluation"
            assert second.labels["kafka_topic"] == settings.reevaluation_topic
            run.cancel()

    finally:
        await worker.shutdown()
