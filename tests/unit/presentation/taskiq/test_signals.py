from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
from taskiq.receiver import Receiver

from src.bootstrap.taskiq.scheduler import create_scheduler
from src.bootstrap.taskiq.worker import create_worker
from src.infra.adapters.event_store.processor import (
    MemberReassessmentProcessor,
    MemberReevaluationProcessor,
)
from src.presentation.taskiq.validator import SignalValidator


@pytest.mark.parametrize(
    ("timestamp", "age"),
    [
        (None, None),
        (123, None),
        ("invalid", None),
        ("2026-12-01T00:00:00", None),
        ("2026-12-01T03:00:00+03:00", None),
        ("2026-12-01T00:00:31Z", None),
        ("2026-11-30T23:59:59Z", 31),
        ("2026-12-01T00:00:00Z", 30),
        ("2026-12-01T00:00:29.750Z", 0.25),
        ("2026-12-01T00:00:30Z", 0),
    ],
)
def test_signal_age(timestamp: object, age: float | None) -> None:
    now = datetime(2026, 12, 1, 0, 0, 30, tzinfo=UTC)

    assert SignalValidator.age_seconds(timestamp, now=now) == age


async def test_send_time_is_fresh_for_each_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    with patch("src.bootstrap.taskiq.scheduler.configure_logging"):
        scheduler = create_scheduler()

    source = scheduler.sources[0]
    await source.startup()
    schedules = await source.get_schedules()
    assert {task.schedule_id for task in schedules} == {
        "guild.reassessment",
        "guild.reevaluation",
    }

    first = datetime(2026, 12, 1, tzinfo=UTC)
    second = first + timedelta(seconds=10)

    for task in schedules:
        with (
            patch("src.presentation.taskiq.middlewares.timestamp.datetime") as clock,
            patch.object(scheduler.broker, "kick") as send,
        ):
            clock.now.side_effect = [first, second]
            await scheduler.on_ready(source, task)
            await scheduler.on_ready(source, task)

        messages = [call.args[0] for call in send.await_args_list]
        assert [msg.labels["created_at"] for msg in messages] == [
            first.isoformat(),
            second.isoformat(),
        ]
        assert "created_at" not in task.labels
        assert messages[0].task_id != messages[1].task_id
        assert (
            task.labels["kafka_topic"]
            == task.task_name.replace("guild.", "guild.taskiq.") + ".v1"
        )


async def test_worker_routes_both_signals(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    with (
        patch("src.bootstrap.taskiq.scheduler.configure_logging"),
        patch("src.bootstrap.taskiq.worker.configure_logging"),
    ):
        scheduler = create_scheduler()
        worker = create_worker()

    source = scheduler.sources[0]
    await source.startup()
    receiver = Receiver(worker, max_async_tasks=1)

    try:
        with (
            patch.object(scheduler.broker, "kick") as send,
            patch.object(
                MemberReassessmentProcessor, "process_next", return_value=None
            ) as reassess,
            patch.object(
                MemberReevaluationProcessor, "process_next", return_value=None
            ) as reevaluate,
        ):
            for task in await source.get_schedules():
                await scheduler.on_ready(source, task)
                await receiver.callback(send.call_args.args[0].message)

            reassess.assert_awaited_once()
            reevaluate.assert_awaited_once()

    finally:
        await worker.state.container.close()
        await source.shutdown()
