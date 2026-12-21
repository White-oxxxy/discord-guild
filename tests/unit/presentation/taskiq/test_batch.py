from datetime import UTC, datetime
from unittest.mock import patch

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.presentation.taskiq import ReviewProvider
from src.infra.adapters.circuit_breaker.breaker import CircuitBreaker
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.event_store.metrics import ReviewMetrics
from src.infra.adapters.event_store.processor import (
    MemberReassessmentProcessor,
    MemberReevaluationProcessor,
)
from src.infra.db.models.member_reassessment import ReassessmentJobStatus
from src.presentation.taskiq.batch import ReviewBatch, WorkerShutdown


@pytest.mark.parametrize("reason", ["empty", "limit", "shutdown", "budget", "error"])
async def test_batch_scope_and_limits(
    reason: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    sessions: list[AsyncSession] = []

    async with create_container(ReviewProvider(), process="worker") as app:
        shutdown = await app.get(WorkerShutdown)

        async def process(
            processor: MemberReevaluationProcessor,
        ) -> ReassessmentJobStatus | None:
            session = processor._session
            sessions.append(session)
            await session.begin()

            if reason == "empty" and len(sessions) == 2:
                return None

            if reason == "shutdown":
                shutdown.event.set()

            if reason == "error":
                raise RuntimeError("job failed")

            return ReassessmentJobStatus.COMPLETED

        async with app() as message:
            batch = await message.get(ReviewBatch)
            assert batch is await app.get(ReviewBatch)

            with (
                patch.object(MemberReevaluationProcessor, "process_next", process),
                patch(
                    "src.presentation.taskiq.batch.monotonic", return_value=0
                ) as clock,
            ):
                if reason == "budget":
                    clock.side_effect = [0, 0, 0, 10]

                now = datetime.now(UTC).isoformat()

                if reason == "error":
                    with pytest.raises(RuntimeError, match="job failed"):
                        await batch.run(MemberReevaluationProcessor, now)
                else:
                    await batch.run(MemberReevaluationProcessor, now)

            assert len(sessions) == {"empty": 2, "limit": 100}.get(reason, 1)
            assert len(set(sessions)) == len(sessions)
            assert all(not session.in_transaction() for session in sessions)


async def test_expired_signal_skips_database(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    async with create_container(ReviewProvider(), process="worker") as app:
        batch = await app.get(ReviewBatch)

        with patch("src.infra.db.factory.CockroachEngineFactory.create") as engine:
            await batch.run(MemberReassessmentProcessor, "2000-01-01T00:00:00Z")
            await batch.run(MemberReassessmentProcessor, None)
            engine.assert_not_called()

        metrics = await app.get(ReviewMetrics)
        queue = metrics.queues["reassessment"]
        assert queue.signals_received == 2
        assert queue.signals_skipped == {"expired": 1, "invalid": 1}
        assert queue.last_successful_poll_timestamp is None
        assert metrics.queues["reevaluation"].signals_received == 0


async def test_empty_probe_resumes_both_queues(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    async with create_container(ReviewProvider(), process="worker") as app:
        batch = await app.get(ReviewBatch)
        breaker = await app.get(CircuitBreaker)
        now = datetime.now(UTC).isoformat()

        with (
            patch(
                "src.infra.adapters.circuit_breaker.breaker.monotonic", return_value=0
            ) as clock,
            patch.object(
                MemberReassessmentProcessor,
                "process_next",
                side_effect=ConnectionRefusedError(),
            ) as first,
            patch.object(
                MemberReevaluationProcessor, "process_next", return_value=None
            ) as second,
        ):
            for _ in range(breaker.settings.failure_threshold):
                with pytest.raises(ConnectionRefusedError):
                    await batch.run(MemberReassessmentProcessor, now)

            assert breaker.state is CircuitState.OPEN
            await batch.run(MemberReevaluationProcessor, now)
            second.assert_not_awaited()

            clock.return_value = breaker.settings.max_delay_seconds
            await batch.run(MemberReevaluationProcessor, "2000-01-01T00:00:00Z")
            second.assert_not_awaited()
            assert breaker.state is CircuitState.OPEN

            await batch.run(MemberReevaluationProcessor, now)
            second.assert_awaited_once()
            assert breaker.state is CircuitState.CLOSED

            first.side_effect = None
            first.return_value = None
            await batch.run(MemberReassessmentProcessor, now)
            assert first.await_count == breaker.settings.failure_threshold + 1
