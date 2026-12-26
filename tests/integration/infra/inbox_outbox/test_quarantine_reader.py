from dataclasses import replace
from datetime import UTC, datetime, timedelta

from dishka import AsyncContainer
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.inbox_outbox.adapters.quarantine_reader import (
    SQLAlchemyQuarantineReader,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    ProcessingBarrier,
    QuarantineSource,
)
from src.infra.db.session import ReadSession, WriteSession
from tests.factories.quarantine_record import kafka_record


async def test_quarantine_reader_isolates_source_and_limits_the_sweep(
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    record = kafka_record()
    barriers = (ProcessingBarrier(scope=BarrierScope.PARTITION),)
    source = QuarantineSource(
        cluster_id=record.cluster_id,
        consumer_group=record.consumer_group,
        topics=((record.topic, record.topic_id), ("other", "other-id")),
    )
    reader = SQLAlchemyQuarantineReader(
        _sessions=await queue_request.get(async_sessionmaker[ReadSession]),
        _source=source,
    )

    assert await reader.read_next(cursor=None) is None
    due = datetime.now(UTC) - timedelta(minutes=1)
    later = due + timedelta(days=1)

    async with session.begin():
        for offset, candidate in enumerate(
            (
                replace(record, cluster_id="previous"),
                replace(record, consumer_group="another"),
                replace(record, topic_id="earlier"),
                replace(record, topic="other"),
                replace(record, topic_id="other-id"),
            )
        ):
            await quarantine.register(
                replace(candidate, offset=offset),
                error_code="schema",
                barriers=barriers,
                next_attempt_at=due,
            )

        for offset, when in ((5, None), (6, later)):
            await quarantine.register(
                replace(record, offset=offset),
                error_code="schema",
                barriers=barriers,
                next_attempt_at=when,
            )

        expected = [
            await quarantine.register(
                replace(record, offset=offset),
                error_code="contract",
                barriers=barriers,
                next_attempt_at=when,
            )
            for offset, when in ((7, due), (8, due), (9, due - timedelta(seconds=1)))
        ]

    first = await reader.read_next(cursor=None)
    assert first is not None
    assert first.entry == expected[2]

    async with session.begin():
        now = await session.scalar(select(func.now()))
        assert now is not None and now > first.cursor.through

        new = await quarantine.register(
            replace(record, offset=10),
            error_code="schema",
            barriers=barriers,
            next_attempt_at=now,
        )
        await quarantine.retry_failed(first.entry, next_attempt_at=None)

    cursor = first.cursor
    for entry in sorted(expected[:2], key=lambda item: item.id):
        result = await reader.read_next(cursor=cursor)
        assert result is not None
        assert result.entry == entry
        assert result.cursor.through == first.cursor.through
        cursor = result.cursor

        async with session.begin():
            await quarantine.retry_failed(entry, next_attempt_at=later)

    assert await reader.read_next(cursor=cursor) is None
    next_sweep = await reader.read_next(cursor=None)
    assert next_sweep is not None
    assert next_sweep.entry == new
