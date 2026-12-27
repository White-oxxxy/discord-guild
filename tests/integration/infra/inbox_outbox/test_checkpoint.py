import asyncio
from dataclasses import replace

import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.inbox_outbox.adapters.checkpoint import (
    SQLAlchemyKafkaCheckpointAdapter,
)
from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    InvalidKafkaCheckpointException,
    StaleKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import kafka_record


async def test_initialize_requires_a_new_partition_and_does_not_grant_ownership(
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(WriteSession)
    store = await queue_request.get(KafkaCheckpointStore)
    source = KafkaCheckpointConvertor.to_partition(kafka_record())

    async with session.begin():
        assert await store.read(source) is None
        initial = await store.initialize(source)
        assert initial == KafkaCheckpoint(
            source=source, next_offset=0, ownership_epoch=0
        )

        with pytest.raises(InvalidKafkaCheckpointException):
            await store.advance(initial, offset=0)

        owner = await store.acquire(initial)
        accepted = await store.advance(owner, offset=0)

    async with session.begin():
        with pytest.raises(StaleKafkaCheckpointException):
            await store.initialize(source)

        assert await store.read(source) == accepted


async def test_progress_is_scoped_to_the_partition_identity(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
) -> None:
    session = await queue_request.get(WriteSession)
    store = await queue_request.get(KafkaCheckpointStore)
    source = acquired_checkpoint.source
    alternatives = (
        replace(source, cluster_id="other"),
        replace(source, topic_id="other"),
        replace(source, consumer_group="other"),
        replace(source, partition=1),
    )

    async with session.begin():
        for other in alternatives:
            assert await store.read(other) is None
            await store.initialize(other)

        await store.advance(acquired_checkpoint, offset=0)

        for other in alternatives:
            assert await store.read(other) == KafkaCheckpoint(
                source=other, next_offset=0, ownership_epoch=0
            )

        renamed = replace(source, topic="other")
        with pytest.raises(InvalidKafkaCheckpointException):
            await store.read(renamed)

        with pytest.raises(StaleKafkaCheckpointException):
            await store.acquire(replace(acquired_checkpoint, source=renamed))


async def test_takeover_returns_latest_offset_and_rejects_late_acquisition(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
) -> None:
    session = await queue_request.get(WriteSession)
    store = await queue_request.get(KafkaCheckpointStore)
    sessions = await queue_request.get(async_sessionmaker[WriteSession])
    source = acquired_checkpoint.source

    async with sessions() as second:
        successor = SQLAlchemyKafkaCheckpointAdapter(_session=second)

        async with second.begin():
            observed = await successor.read(source)
            assert observed is not None
            assert observed == acquired_checkpoint

        async with session.begin():
            committed = await store.advance(acquired_checkpoint, offset=0)

        async with second.begin():
            owner = await successor.acquire(observed)
            assert owner == replace(committed, ownership_epoch=2)

        async with session.begin():
            with pytest.raises(StaleKafkaCheckpointException):
                await store.acquire(observed)

            with pytest.raises(StaleKafkaCheckpointException):
                await store.advance(committed, offset=1)

            assert await store.read(source) == owner

            returned = await store.acquire(owner)
            assert returned == replace(owner, ownership_epoch=3)

        async with second.begin():
            with pytest.raises(StaleKafkaCheckpointException):
                await successor.advance(owner, offset=1)

            assert await successor.read(source) == returned


async def test_two_concurrent_claims_cannot_both_replace_the_same_owner(
    queue_request: AsyncContainer,
    acquired_checkpoint: KafkaCheckpoint,
) -> None:
    sessions = await queue_request.get(async_sessionmaker[WriteSession])
    retry = await queue_request.get(TransactionRetry)

    async def claim() -> KafkaCheckpoint:
        async with sessions.begin() as session:
            store = SQLAlchemyKafkaCheckpointAdapter(_session=session)
            return await store.acquire(acquired_checkpoint)

    results = await asyncio.gather(
        retry.run(claim), retry.run(claim), return_exceptions=True
    )

    owner = replace(acquired_checkpoint, ownership_epoch=2)
    assert results.count(owner) == 1
    assert sum(isinstance(item, StaleKafkaCheckpointException) for item in results) == 1

    async with sessions.begin() as session:
        store = SQLAlchemyKafkaCheckpointAdapter(_session=session)
        assert await store.read(owner.source) == owner
