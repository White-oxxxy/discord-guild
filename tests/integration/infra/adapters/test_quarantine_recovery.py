import asyncio
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest
from asyncpg import Connection, StatementCompletionUnknownError
from confluent_kafka import Message
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError

from src.bootstrap.ioc.container import create_container
from src.bootstrap.quarantine import run_quarantine
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineTransitionException,
    QuarantinePendingException,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import (
    Quarantine,
    QuarantineReader,
)
from src.infra.adapters.inbox_outbox.processors.quarantine import QuarantineProcessor
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord, QuarantineStatus
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.message_broker.topology import KafkaRoutes
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import register_due


async def test_manual_resume_after_limit_can_race_with_kafka_redelivery(
    consumer_app: AsyncContainer,
    assigned_generation: int,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    config_path: Path,
) -> None:
    with config_path.open("a") as config:
        config.write("\n[kafka.quarantine]\nmax_attempts = 1\n")

    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)

    async with session.begin():
        entry = await register_due(quarantine, collector_record)

    async with create_container(process="consumer") as app, app() as request:
        reader = await app.get(QuarantineReader)
        processor = await request.get(QuarantineProcessor)
        writer = await request.get(WriteSession)

        async def missing(*args: object, **kwargs: object) -> None:
            assert not writer.in_transaction()
            raise SchemaRegistryError(404, 40403, "Schema not found")

        with patch.object(AsyncSchemaRegistryClient, "get_schema", side_effect=missing):
            await processor.process(entry)

        assert await reader.read_next(cursor=None) is None

        async with session.begin():
            manual = await quarantine.get(entry.id)
            assert manual is not None
            assert manual.status is QuarantineStatus.MANUAL
            assert manual.version == manual.attempts == 1

            with pytest.raises(InvalidQuarantineTransitionException):
                await processor.process(manual)

            assert entry.next_attempt_at is not None
            await quarantine.resume(manual, next_attempt_at=entry.next_attempt_at)

        candidate = await reader.read_next(cursor=None)
        assert candidate is not None
        assert candidate.entry.version == 2
        assert candidate.entry.attempts == 1

        records = await app.get(KafkaRecordCodec)

        async with consumer_app() as other:
            consumer = await other.get(CollectorConsumer)

            async def redeliver() -> None:
                await consumer.consume(
                    records.decode(collector_record), generation=assigned_generation
                )

            async def during_retry() -> None:
                try:
                    await redeliver()
                except QuarantinePendingException:
                    return

            await asyncio.gather(
                during_retry(),
                processor.process(candidate.entry),
            )
            await redeliver()

        assert await reader.read_next(cursor=None) is None

    async with session.begin():
        accepted = await quarantine.get(entry.id)
        assert accepted is not None
        assert accepted.status is QuarantineStatus.ADMITTED
        assert accepted.record == entry.record
        assert accepted.version == 3
        assert accepted.attempts == 2
        assert len((await session.scalars(select(InboxDeliveryModel.id))).all()) == 2


@pytest.mark.parametrize("mismatch", [True, False])
async def test_consumer_rechecks_topology_and_stop_before_replay(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    mismatch: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    stop = asyncio.Event()

    async with session.begin():
        entry = await register_due(quarantine, collector_record)

    async def verify(*args: object) -> None:
        stop.set()

        if mismatch:
            raise KafkaTopologyMismatchException()

    with (
        patch.object(KafkaRoutes, "verify", side_effect=verify) as check,
        patch.object(CollectorRecordDecoder, "decode") as decode,
    ):
        async with asyncio.timeout(5):
            await run_quarantine(consumer_app, stop)

        check.assert_awaited_once()
        decode.assert_not_awaited()

    async with session.begin():
        assert await quarantine.get(entry.id) == entry
        assert await session.scalar(select(InboxDeliveryModel.id)) is None


@pytest.mark.parametrize("committed", [True, False])
async def test_admission_with_lost_commit_response_is_resolved_by_next_read(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    committed: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    reader = await consumer_app.get(QuarantineReader)

    async with session.begin():
        entry = await register_due(quarantine, collector_record)

    execute = Connection.execute
    commits = 0

    async def interrupt(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal commits

        if query != "COMMIT;":
            return await execute(connection, query, *args, timeout=timeout)

        commits += 1
        await execute(
            connection, query if committed else "ROLLBACK;", *args, timeout=timeout
        )
        raise StatementCompletionUnknownError("statement completion unknown")

    async with consumer_app() as request:
        processor = await request.get(QuarantineProcessor)

        with patch.object(Connection, "execute", interrupt), pytest.raises(DBAPIError):
            await processor.process(entry)

    assert commits == 1
    candidate = await reader.read_next(cursor=None)

    async with session.begin():
        deliveries = (await session.scalars(select(InboxDeliveryModel.id))).all()
        bound = await session.scalar(
            select(InboxProcessingBarrierModel.command_delivery_id)
        )

        if committed:
            assert candidate is None
            assert len(deliveries) == 2
            assert bound in deliveries

        else:
            assert candidate is not None
            assert candidate.entry == entry
            assert not deliveries
            assert bound is None

    if candidate is not None:
        async with consumer_app() as request:
            processor = await request.get(QuarantineProcessor)
            await processor.process(candidate.entry)

    async with session.begin():
        saved = await quarantine.get(entry.id)
        assert saved is not None
        assert saved.status is QuarantineStatus.ADMITTED
        assert saved.attempts == saved.version == 1
        assert len((await session.scalars(select(InboxDeliveryModel.id))).all()) == 2


@pytest.mark.parametrize("status", [403, 503])
async def test_registry_error_preserves_decision_and_does_not_block_next_record(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    status: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    decode_record = (await consumer_app.get(CollectorRecordDecoder)).decode

    async with session.begin():
        blocked = await register_due(quarantine, collector_record)
        following = await register_due(quarantine, replace(collector_record, offset=1))

    stop = asyncio.Event()
    calls: list[int | None] = []

    async def decode(message: Message) -> BaseIntegrationEvent:
        calls.append(message.offset())

        if message.offset() == 0:
            with patch.object(
                AsyncSchemaRegistryClient,
                "get_schema",
                side_effect=SchemaRegistryError(
                    status, -1, "private registry response"
                ),
            ):
                return await decode_record(message)

        stop.set()
        return await decode_record(message)

    with patch.object(CollectorRecordDecoder, "decode", side_effect=decode):
        async with asyncio.timeout(10):
            await run_quarantine(consumer_app, stop)

    assert calls == [0, 1]
    assert "private registry response" not in caplog.text
    expected_error = (
        "SchemaRegistryRequestException"
        if status == 403
        else "SchemaRegistryUnavailableException"
    )
    assert [
        getattr(item, "error_type", None)
        for item in caplog.records
        if item.getMessage() == "Quarantine retry interrupted"
    ] == [expected_error]

    async with session.begin():
        assert await quarantine.get(blocked.id) == blocked
        admitted = await quarantine.get(following.id)
        assert admitted is not None
        assert admitted.status is QuarantineStatus.ADMITTED
        assert admitted.attempts == admitted.version == 1
        assert len((await session.scalars(select(InboxDeliveryModel.id))).all()) == 2
