import asyncio
import os
from dataclasses import replace
from statistics import median, quantiles
from time import perf_counter
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import MessageStatus, OutboxMessage
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.outbox_order import OutboxExperiment, WriteMode

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Explicit Outbox comparison only"
)

WRITE_ONLY = os.getenv("GUILD_OUTBOX_WRITE_ONLY") == "1"
BATCHES = 48 if WRITE_ONLY else 16
SIZE = 8


@pytest.mark.parametrize("keys", [1, 2])
@pytest.mark.parametrize(
    "mode",
    list(WriteMode)
    if WRITE_ONLY
    else [WriteMode.CURRENT, WriteMode.POSITIONS, WriteMode.COMBINED],
)
async def test_two_outbox_writers(
    migration_engine: AsyncEngine,
    outgoing: OutboxEventMapper,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
    mode: WriteMode,
    keys: int,
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=mode)
    sessions = async_sessionmaker(migration_engine)
    retry = TransactionRetry()
    attempts = 0
    elapsed: list[float] = []
    ready = asyncio.Barrier(2)
    expected: set[tuple[UUID, ...]] = set()

    def batch(key: str) -> list[OutboxMessage]:
        return [
            outgoing.to_message(
                replace(
                    member_snapshot,
                    event_id=uuid4(),
                    aggregate_id=str(uuid4()),
                    guild_id=key,
                    user_id=str(1000 + i),
                    membership_id=uuid4(),
                )
            )
            for i in range(SIZE)
        ]

    async def writer(key: str) -> None:
        batches = [batch(key) for _ in range(BATCHES)]

        expected.update(
            tuple(message.event_id for message in items) for items in batches
        )

        async with sessions() as session:
            await session.connection()
            await session.rollback()
            await ready.wait()

            for items in batches:

                async def write() -> None:
                    nonlocal attempts
                    attempts += 1
                    async with session.begin():
                        await queue.append(session, key, items)

                start = perf_counter()
                await retry.run(write)
                elapsed.append((perf_counter() - start) * 1000)

    async with asyncio.TaskGroup() as group:
        group.create_task(writer("11"))
        group.create_task(writer("11" if keys == 1 else "12"))

    count = 2 * BATCHES * SIZE

    if mode in (WriteMode.CURRENT, WriteMode.PLAIN):
        async with sessions.begin() as session:
            stored = await session.scalars(select(OutboxMessageModel.event_id))
            assert set(stored) == {
                event_id for batch_ids in expected for event_id in batch_ids
            }

    else:
        async with sessions.begin() as session:
            columns = queue.messages.c
            for key in ("11", "12")[:keys]:
                rows = await session.execute(
                    select(columns.ordering_position, columns.event_id)
                    .where(columns.ordering_key == key)
                    .order_by(columns.ordering_position)
                )
                positions, identities = zip(*rows, strict=True)
                assert list(positions) == list(range(1, count // keys + 1))

                for start in range(0, len(identities), SIZE):
                    expected.remove(identities[start : start + SIZE])

            assert not expected

    if WRITE_ONLY:
        print(
            f"mode={mode} keys={keys} retries={attempts - len(elapsed)} "
            f"median_ms={median(elapsed):.2f} p95_ms={quantiles(elapsed, n=20, method='inclusive')[-1]:.2f}"
        )
        return

    reads: list[float] = []

    for _ in range(count):
        async with sessions.begin() as session:
            start = perf_counter()
            event_id = await queue.claim(session)
            reads.append((perf_counter() - start) * 1000)
            assert event_id is not None

            await session.execute(
                update(OutboxMessageModel)
                .where(OutboxMessageModel.event_id == event_id)
                .values(status=MessageStatus.PUBLISHED)
            )

    async with sessions.begin() as session:
        assert await queue.claim(session) is None

    print(
        f"mode={mode} keys={keys} retries={attempts - len(elapsed)} "
        f"batch_median_ms={median(elapsed):.2f} claim_median_ms={median(reads):.2f}"
    )
