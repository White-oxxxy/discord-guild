from dataclasses import replace
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

import pytest
from asyncpg import Connection, StatementCompletionUnknownError
from confluent_kafka import Consumer
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError

from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantinePendingException,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    KafkaRecord,
    ProcessingBarrier,
    QuarantineEntry,
    QuarantineStatus,
)
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.message_broker.topology import KafkaRoutes
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import WriteSession


@pytest.mark.parametrize("failure", ["metadata", "revoked", "serialization"])
async def test_registration_rechecks_assignment_and_retries_only_the_write(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    assigned_generation: int,
    failure: str,
) -> None:
    session = await queue_request.get(WriteSession)
    assignment = await consumer_app.get(KafkaAssignment)
    records = await consumer_app.get(KafkaRecordCodec)
    decode = (await consumer_app.get(CollectorRecordDecoder)).decode
    record = replace(collector_record, key=None)
    writes = 0

    async with consumer_app() as request:
        writer = await request.get(WriteSession)
        consumer = await request.get(CollectorConsumer)
        quarantine = await request.get(Quarantine)
        register = quarantine.register

        async def interrupt(
            source: KafkaRecord,
            *,
            error_code: str,
            barriers: tuple[ProcessingBarrier, ...],
            next_attempt_at: datetime | None = None,
            retry_after: timedelta | None = None,
        ) -> QuarantineEntry:
            nonlocal writes
            writes += 1
            entry = await register(
                source,
                error_code=error_code,
                barriers=barriers,
                next_attempt_at=next_attempt_at,
                retry_after=retry_after,
            )

            if failure == "revoked":
                assignment.revoke(Mock(spec=Consumer), [])

            elif writes == 1:
                await writer.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )

            return entry

        topology = KafkaTopologyMismatchException() if failure == "metadata" else None
        expected = (
            QuarantinePendingException
            if failure == "serialization"
            else KafkaTopologyMismatchException
        )

        with (
            patch.object(KafkaRoutes, "verify", side_effect=topology) as verify,
            patch.object(CollectorRecordDecoder, "decode", wraps=decode) as decoder,
            patch.object(quarantine, "register", side_effect=interrupt),
            pytest.raises(expected),
        ):
            await consumer.consume(
                records.decode(record), generation=assigned_generation
            )

        decoder.assert_awaited_once()
        verify.assert_awaited_once()
        assert not writer.in_transaction()

    async with session.begin():
        refusals = (await session.scalars(select(KafkaQuarantineModel.id))).all()
        barriers = (
            await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        ).all()

        if failure == "serialization":
            assert writes == 2
            assert len(refusals) == 1
            assert barriers == refusals

        else:
            assert writes == (1 if failure == "revoked" else 0)
            assert not refusals
            assert not barriers


@pytest.mark.parametrize("committed", [True, False])
async def test_unknown_registration_result_converges_on_the_next_delivery(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    assigned_generation: int,
    committed: bool,
) -> None:
    records = await consumer_app.get(KafkaRecordCodec)
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    record = replace(collector_record, key=None)
    decode = (await consumer_app.get(CollectorRecordDecoder)).decode
    execute = Connection.execute
    commits = 0

    async def interrupt(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal commits
        if query == "COMMIT;":
            commits += 1
            if commits == 2:
                await execute(
                    connection,
                    query if committed else "ROLLBACK;",
                    *args,
                    timeout=timeout,
                )
                raise StatementCompletionUnknownError("statement completion unknown")

        return await execute(connection, query, *args, timeout=timeout)

    async with consumer_app() as request:
        consumer = await request.get(CollectorConsumer)

        with patch.object(Connection, "execute", interrupt), pytest.raises(DBAPIError):
            await consumer.consume(
                records.decode(record), generation=assigned_generation
            )

    assert commits == 2

    async with session.begin():
        previous = await quarantine.find(record)
        assert (previous is not None) is committed

    async with consumer_app() as request:
        consumer = await request.get(CollectorConsumer)

        with (
            patch.object(CollectorRecordDecoder, "decode", wraps=decode) as decoder,
            pytest.raises(QuarantinePendingException),
        ):
            await consumer.consume(
                records.decode(record), generation=assigned_generation
            )

        assert decoder.await_count == (0 if committed else 1)

    async with session.begin():
        saved = await quarantine.find(record)
        assert saved is not None
        assert saved.status is QuarantineStatus.MANUAL
        assert saved.version == saved.attempts == 0

        if committed:
            assert saved == previous

        assert (
            await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        ).all() == [saved.id]
