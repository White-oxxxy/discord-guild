import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from unittest.mock import patch
from uuid import uuid4

import pytest
from asyncpg import Connection, StatementCompletionUnknownError
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.adapters.checkpoint import (
    SQLAlchemyKafkaCheckpointAdapter,
)
from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    StaleKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.inbox_outbox.processors.receipt import KafkaInboxWriter
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import kafka_record
from tests.ioc.database import engine_provider


@pytest.mark.parametrize("transfer", [False, True])
async def test_serialization_retry_preserves_original_owner_and_position(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    transfer: bool,
) -> None:
    writer = await queue_request.get(KafkaInboxWriter)
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    sessions = await queue_request.get(async_sessionmaker[WriteSession])
    advance = SQLAlchemyKafkaCheckpointAdapter.advance
    attempts: list[KafkaCheckpoint] = []

    async def interrupt(
        adapter: SQLAlchemyKafkaCheckpointAdapter,
        expected: KafkaCheckpoint,
        *,
        offset: int,
    ) -> KafkaCheckpoint:
        attempts.append(expected)

        if len(attempts) == 1:
            if transfer:
                async with sessions.begin() as second:
                    successor = SQLAlchemyKafkaCheckpointAdapter(_session=second)
                    await successor.acquire(expected)
            else:
                await advance(adapter, expected, offset=offset)

            await session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

        return await advance(adapter, expected, offset=offset)

    with patch.object(SQLAlchemyKafkaCheckpointAdapter, "advance", interrupt):
        operation = writer.write(
            kafka_record(), quarantined_member, expected=acquired_checkpoint
        )

        if transfer:
            with pytest.raises(StaleKafkaCheckpointException):
                await operation
        else:
            assert await operation == replace(acquired_checkpoint, next_offset=1)

    assert attempts == [acquired_checkpoint, acquired_checkpoint]
    assert not session.in_transaction()

    async with session.begin():
        expected = (
            replace(acquired_checkpoint, ownership_epoch=2)
            if transfer
            else replace(acquired_checkpoint, next_offset=1)
        )
        assert await store.read(expected.source) == expected

        events = list(await session.scalars(select(InboxMessageModel.event_id)))
        deliveries = list(await session.scalars(select(InboxDeliveryModel.event_id)))
        assert events == ([] if transfer else [quarantined_member.event_id])
        assert deliveries == events * 2


@contextmanager
def _lost_commit_response(*, committed: bool) -> Iterator[None]:
    execute = Connection.execute
    commits = 0

    async def interrupt(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal commits

        if query != "COMMIT;":
            return await execute(connection, query, *args, timeout=timeout)

        commits += 1
        await execute(connection, query if committed else "ROLLBACK;", timeout=timeout)
        raise StatementCompletionUnknownError("statement completion unknown")

    with patch.object(Connection, "execute", interrupt), pytest.raises(DBAPIError):
        yield

    assert commits == 1


@pytest.mark.parametrize("committed", [True, False])
async def test_uncertain_acquisition_requires_a_fresh_claim(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
    committed: bool,
) -> None:
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)

    with _lost_commit_response(committed=committed):
        async with session.begin():
            await store.acquire(acquired_checkpoint)

    async with session.begin():
        observed = await store.read(acquired_checkpoint.source)
        assert observed is not None
        assert observed.ownership_epoch == 1 + int(committed)
        assert observed.next_offset == 0

    async with session.begin():
        fresh = await store.acquire(observed)
        assert fresh.ownership_epoch == observed.ownership_epoch + 1

        with pytest.raises(StaleKafkaCheckpointException):
            await store.advance(observed, offset=0)

        with pytest.raises(StaleKafkaCheckpointException):
            await store.acquire(acquired_checkpoint)

        assert await store.read(fresh.source) == fresh


@pytest.mark.parametrize("committed", [True, False])
async def test_unknown_commit_is_reconciled_without_automatic_retry(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    committed: bool,
) -> None:
    writer = await queue_request.get(KafkaInboxWriter)
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    record = kafka_record()

    with _lost_commit_response(committed=committed):
        await writer.write(record, quarantined_member, expected=acquired_checkpoint)

    async with session.begin():
        actual = await store.read(acquired_checkpoint.source)
        assert actual is not None
        assert actual == replace(acquired_checkpoint, next_offset=int(committed))
        existing = list(await session.scalars(select(InboxDeliveryModel.id)))
        assert len(existing) == 2 * int(committed)

    confirmed = await writer.write(record, quarantined_member, expected=actual)
    assert confirmed == replace(acquired_checkpoint, next_offset=1)

    async with session.begin():
        assert await store.read(confirmed.source) == confirmed
        saved = list(await session.scalars(select(InboxDeliveryModel.id)))
        assert len(saved) == 2

        if committed:
            assert set(saved) == set(existing)


@pytest.mark.parametrize("same_event", [True, False])
async def test_concurrent_receipts_preserve_one_delivery_set_per_event(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    same_event: bool,
) -> None:
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    second = acquired_checkpoint
    other_event = quarantined_member

    if same_event:
        async with session.begin():
            initial = await store.initialize(
                replace(acquired_checkpoint.source, partition=1)
            )
            second = await store.acquire(initial)
    else:
        other_event = replace(quarantined_member, event_id=uuid4())

    async def write(
        owner: KafkaCheckpoint, event: GuildMemberObservedIntegrationEvent
    ) -> KafkaCheckpoint | None:
        async with app() as request:
            writer = await request.get(KafkaInboxWriter)
            record = replace(kafka_record(), partition=owner.source.partition)

            try:
                return await writer.write(record, event, expected=owner)
            except StaleKafkaCheckpointException:
                return None

    async with create_container(engine_provider(migration_engine)) as app:
        first_result, second_result = await asyncio.gather(
            write(acquired_checkpoint, quarantined_member),
            write(second, other_event),
        )

    if same_event:
        assert first_result == replace(acquired_checkpoint, next_offset=1)
        assert second_result == replace(second, next_offset=1)
    else:
        assert (first_result is None) != (second_result is None)

    winner = quarantined_member if first_result is not None else other_event

    async with session.begin():
        for owner in (acquired_checkpoint, second):
            assert await store.read(owner.source) == replace(owner, next_offset=1)

        assert list(await session.scalars(select(InboxMessageModel.event_id))) == [
            winner.event_id
        ]
        row = InboxDeliveryModel
        deliveries = (
            await session.execute(select(row.event_id, row.subscription))
        ).all()
        assert set(deliveries) == {
            (winner.event_id, InboxSubscription.COMMAND),
            (winner.event_id, InboxSubscription.EVIDENCE),
        }
