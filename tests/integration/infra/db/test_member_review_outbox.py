from pathlib import Path

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.domain.event_store.base import MEMBER_HISTORY
from src.infra.adapters.event_store.processor import (
    MemberReassessmentProcessor,
    MemberReevaluationProcessor,
)
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxPayloadTooLargeException,
)
from src.infra.adapters.inbox_outbox.writing.writer import OutboxBatchWriter
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.db.models.event_store import EventSequenceEntryModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.outbox import OutboxCounterModel, OutboxMessageModel
from tests.fixtures.member_reassessment import process_ready_job
from tests.ioc.database import engine_provider


@pytest.fixture(autouse=True)
def ordered_reviews(queue_request: AsyncContainer, config_path: Path) -> None:
    with config_path.open("a") as config:
        config.write("""
[outbox.write]
enabled = true
max_rows = 1
max_payload_bytes = 1048576
""")


async def assert_publications(
    session: AsyncSession, history_size: int, published: tuple[int, ...]
) -> None:
    revisions = await session.execute(
        select(EventSequenceEntryModel.position, EventSequenceEntryModel.id)
        .where(EventSequenceEntryModel.sequence_name == MEMBER_HISTORY)
        .order_by(EventSequenceEntryModel.position)
    )
    history = {int(position): identity for position, identity in revisions}
    assert list(history) == list(range(1, history_size + 1))

    (counter,) = await session.execute(
        select(OutboxCounterModel.ordering_key, OutboxCounterModel.last_position)
    )
    assert counter.last_position == len(published)

    messages = await session.execute(
        select(
            OutboxMessageModel.ordering_key,
            OutboxMessageModel.ordering_position,
            OutboxMessageModel.event_id,
        ).order_by(OutboxMessageModel.ordering_position)
    )
    assert messages.all() == [
        (counter.ordering_key, position, history[revision])
        for position, revision in enumerate(published, start=1)
    ]


@pytest.mark.parametrize("failure", ["serialization", "payload"])
@pytest.mark.usefixtures("reassessment")
async def test_reassessment_publication(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    processor = await queue_request.get(MemberReassessmentProcessor)
    session = await queue_request.get(AsyncSession)

    if failure == "serialization":
        await retry_after_write(processor, monkeypatch)

    else:
        await reject_payload(migration_engine, config_path, MemberReassessmentProcessor)

        async with session.begin():
            await assert_publications(session, 2, (2,))
            (job,) = await session.scalars(select(MemberReassessmentJobModel))
            retry_now(job)

        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED

    assert await processor.process_next() is None

    async with session.begin():
        await assert_publications(session, 3, (2, 3))
        (completed,) = await session.scalars(select(MemberReassessmentJobModel))
        assert completed.status is ReassessmentJobStatus.COMPLETED
        assert completed.attempts == (2 if failure == "payload" else 1)
        assert completed.last_error_code is None


@pytest.mark.parametrize("failure", ["serialization", "payload"])
@pytest.mark.usefixtures("ready_confirmation")
async def test_reevaluation_publication(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    processor = await queue_request.get(MemberReevaluationProcessor)
    session = await queue_request.get(AsyncSession)

    if failure == "serialization":
        await retry_after_write(processor, monkeypatch)

    else:
        await reject_payload(migration_engine, config_path, MemberReevaluationProcessor)

        async with session.begin():
            await assert_publications(session, 5, (2, 5))
            (failed,) = await session.scalars(
                select(MemberReevaluationJobModel).where(
                    MemberReevaluationJobModel.last_error_code.is_not(None)
                )
            )
            retry_now(failed)

        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED

    assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED
    assert await processor.process_next() is None

    async with session.begin():
        await assert_publications(session, 6, (2, 5, 6))
        jobs = list(await session.scalars(select(MemberReevaluationJobModel)))
        assert sorted(job.attempts for job in jobs) == [
            1,
            2 if failure == "payload" else 1,
        ]
        assert all(job.status is ReassessmentJobStatus.COMPLETED for job in jobs)
        assert all(job.last_error_code is None for job in jobs)


async def retry_after_write(
    processor: MemberReassessmentProcessor | MemberReevaluationProcessor,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write = OutboxBatchWriter.write
    calls = 0

    async def interrupt(
        writer: OutboxBatchWriter,
        session: AsyncSession,
        events: tuple[BaseIntegrationEvent, ...],
    ) -> None:
        nonlocal calls
        await write(writer, session, events)
        calls += 1

        if calls == 1:
            try:
                await session.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )
            except DBAPIError as error:
                assert getattr(error.orig, "sqlstate", None) == "40001"
                raise

    monkeypatch.setattr(OutboxBatchWriter, "write", interrupt)
    assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED
    assert calls == 2


async def reject_payload(
    engine: AsyncEngine,
    config_path: Path,
    processor_type: type[MemberReassessmentProcessor]
    | type[MemberReevaluationProcessor],
) -> None:
    config_path.write_text(
        config_path.read_text().replace(
            "max_payload_bytes = 1048576", "max_payload_bytes = 1"
        )
    )

    async with create_container(engine_provider(engine)) as app, app() as request:
        processor = await request.get(processor_type)
        assert await process_ready_job(processor) is ReassessmentJobStatus.PENDING


def retry_now(job: MemberReassessmentJobModel | MemberReevaluationJobModel) -> None:
    assert job.status is ReassessmentJobStatus.PENDING
    assert job.attempts == 1
    assert job.last_error_code == OutboxPayloadTooLargeException.__name__
    assert job.next_attempt_at > job.created_at

    job.next_attempt_at = job.created_at
