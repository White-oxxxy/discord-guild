import asyncio
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import MessageStatus, OutboxMessage
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from tests.factories.outbox_order import (
    MAX_PAYLOAD_BYTES,
    MAX_ROWS,
    OutboxExperiment,
    OutboxPayloadTooLarge,
    WriteMode,
    chunks,
)


@pytest.fixture
def sample(
    outgoing: OutboxEventMapper, member_snapshot: GuildMemberSnapshotIntegrationEvent
) -> OutboxMessage:
    return outgoing.to_message(member_snapshot)


def message(sample: OutboxMessage, key: str, index: int) -> OutboxMessage:
    return replace(
        sample,
        id=uuid4(),
        event_id=uuid4(),
        aggregate_id=str(uuid4()),
        created_at=sample.created_at + timedelta(seconds=index),
        payload={**sample.payload, "guild_id": key, "user_id": str(index + 100)},
    )


async def test_grouped_claim_leaves_other_heads_available(
    migration_engine: AsyncEngine, sample: OutboxMessage
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=WriteMode.COMBINED)
    sessions = async_sessionmaker(migration_engine)
    first, second, other = [
        message(sample, key, i) for i, key in enumerate(("11", "11", "12"))
    ]

    async with sessions.begin() as writer:
        await queue.append_many(writer, {"12": [other], "11": [first, second]})

    async with sessions() as sender, sessions() as worker, asyncio.timeout(5):
        claimed = await queue.claim(sender, grouped=True)
        following = await queue.claim(worker, grouped=True)
        assert {claimed, following} == {first.event_id, other.event_id}


async def test_concurrent_multikey_transactions(
    migration_engine: AsyncEngine, sample: OutboxMessage
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=WriteMode.COMBINED)
    sessions = async_sessionmaker(migration_engine)
    retry = TransactionRetry()
    ready = asyncio.Barrier(2)
    left = {
        key: [message(sample, key, i) for i in range(MAX_ROWS + 1)]
        for key in ("11", "12")
    }
    right = {key: [message(sample, key, i) for i in range(3)] for key in ("12", "11")}

    async def writer(groups: dict[str, list[OutboxMessage]]) -> None:
        async def write() -> None:
            async with sessions.begin() as session:
                await queue.append_many(session, groups)

        await ready.wait()
        await retry.run(write)

    async with asyncio.timeout(15), asyncio.TaskGroup() as group:
        group.create_task(writer(left))
        group.create_task(writer(right))

    columns = queue.messages.c
    order = []
    async with sessions.begin() as session:
        for key in left:
            rows = await session.execute(
                select(columns.ordering_position, columns.event_id)
                .where(columns.ordering_key == key)
                .order_by(columns.ordering_position)
            )
            positions, ids = zip(*rows, strict=True)
            assert positions == tuple(range(1, MAX_ROWS + 5))
            left_ids = tuple(item.event_id for item in left[key])
            right_ids = tuple(item.event_id for item in right[key])
            assert ids in (left_ids + right_ids, right_ids + left_ids)
            order.append(ids[0] == left_ids[0])

    assert order[0] == order[1]


async def test_last_chunk_failure_rolls_back_every_key(
    migration_engine: AsyncEngine, sample: OutboxMessage
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=WriteMode.COMBINED)
    sessions = async_sessionmaker(migration_engine)
    first = message(sample, "11", 0)
    batch = [message(sample, "12", i) for i in range(MAX_ROWS)]
    duplicate = replace(message(sample, "12", MAX_ROWS), event_id=first.event_id)

    with pytest.raises(IntegrityError):
        async with sessions.begin() as session:
            await queue.append_many(session, {"11": [first], "12": [*batch, duplicate]})

    assert queue.counters is not None

    async with sessions.begin() as session:
        assert (await session.execute(select(queue.messages))).first() is None
        assert (await session.execute(select(queue.counters))).first() is None
        await queue.append_many(session, {"11": [first], "12": batch[:1]})

    async with sessions.begin() as session:
        assert list(
            await session.scalars(select(queue.messages.c.ordering_position))
        ) == [1, 1]


async def test_payload_limit(
    migration_engine: AsyncEngine, sample: OutboxMessage
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=WriteMode.COMBINED)
    sessions = async_sessionmaker(migration_engine)
    exact = replace(sample, payload={"data": "x" * (MAX_PAYLOAD_BYTES - 12)})
    too_large = replace(sample, payload={"data": "x" * (MAX_PAYLOAD_BYTES - 11)})
    small = message(sample, "11", 1)

    assert [len(part) for part in chunks([exact, small])] == [1, 1]

    with pytest.raises(OutboxPayloadTooLarge):
        async with sessions.begin() as session:
            await queue.append_many(session, {"11": [small], "12": [too_large]})

    async with sessions.begin() as session:
        await queue.append_many(session, {"11": [exact, small]})

    async with sessions.begin() as session:
        positions = await session.scalars(
            select(queue.messages.c.ordering_position).order_by(
                queue.messages.c.ordering_position
            )
        )
        assert list(positions) == [1, 2]


async def test_probe_rechecks_stale_candidate(
    migration_engine: AsyncEngine, sample: OutboxMessage
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=WriteMode.COMBINED)
    sessions = async_sessionmaker(migration_engine)
    first, second, other = [
        message(sample, key, i) for i, key in enumerate(("11", "11", "12"))
    ]

    async with sessions.begin() as writer:
        await queue.append_many(writer, {"12": [other], "11": [first, second]})

    async with sessions() as reader:
        hints = await queue.probe(reader)
        assert hints == [first.id, other.id]

        async with sessions.begin() as sender:
            await sender.execute(
                update(queue.messages)
                .where(queue.messages.c.id == first.id)
                .values(status=MessageStatus.FAILED)
            )

        async with reader.begin():
            assert await queue.claim_available(reader, hints) == other.event_id
