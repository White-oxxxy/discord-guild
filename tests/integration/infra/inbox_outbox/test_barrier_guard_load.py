import asyncio
import os
from collections import Counter
from collections.abc import Iterator
from dataclasses import replace
from math import ceil
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.transactional_manager.retry import (
    TransactionRetry,
    is_serialization_conflict,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import Guard, acquire, finish, prepare_progress
from tests.factories.barrier_queue import prepare_queue
from tests.factories.guild_barrier import GuildBarrierProbe
from tests.factories.quarantine_record import kafka_record
from tests.fixtures.sql_cluster import temporary_cluster


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


async def deliver(
    session: AsyncSession, guild: str, subscription: InboxSubscription
) -> None:
    probe = GuildBarrierProbe(session=session, projected=True)
    identity = await probe.claim(guild, subscription)
    assert identity is not None

    delivery = InboxDeliveryModel
    await session.execute(
        update(delivery)
        .where(delivery.event_id == identity, delivery.subscription == subscription)
        .values(status=MessageStatus.PROCESSED)
    )


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated guard comparison"
)
@pytest.mark.parametrize("hot", [False, True])
@pytest.mark.parametrize("strategy", list(Guard))
async def test_guard_cost(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    strategy: Guard,
    hot: bool,
) -> None:
    depth = 60
    await prepare_progress(migration_engine)
    await prepare_queue(migration_engine, 1 if hot else 3, depth=depth)

    async with migration_engine.begin() as conn:
        await conn.exec_driver_sql("""
            INSERT INTO directory_progress (guild_id, applied_position)
            SELECT DISTINCT queue_key, 100 FROM inbox_deliveries
        """)

    counts: Counter[str] = Counter()
    durations: list[float] = []
    ready = asyncio.Barrier(3)

    def count_sql(*args: object) -> None:
        counts["sql"] += 1

    async def worker(guild: str, subscription: InboxSubscription | None) -> None:
        retry = TransactionRetry()
        async with checkpoint_app() as scope:
            session = await scope.get(AsyncSession)
            quarantine = await scope.get(Quarantine)
            label = subscription.value if subscription else "register"

            async def process(offset: int) -> None:
                counts["attempts"] += 1
                async with session.begin():
                    revisions = await acquire(session, strategy, guild)
                    if subscription is None:
                        await quarantine.register(
                            replace(kafka_record(), offset=offset),
                            error_code="inbox_message_conflict",
                            barriers=(
                                ProcessingBarrier(
                                    scope=BarrierScope.GUILD,
                                    guild_id=guild,
                                    first_blocked_position=200 + offset,
                                ),
                            ),
                        )
                    else:
                        await deliver(session, guild, subscription)

                    await finish(
                        session,
                        strategy,
                        revisions,
                        advance=subscription is InboxSubscription.COMMAND,
                    )

            await ready.wait()
            for offset in range(depth):
                start = perf_counter()
                try:
                    await retry.run(lambda offset=offset: process(offset))
                except DBAPIError as error:
                    if not is_serialization_conflict(error):
                        raise
                    counts["exhausted"] += 1
                else:
                    counts[label] += 1
                durations.append((perf_counter() - start) * 1000)

    event.listen(migration_engine.sync_engine, "before_cursor_execute", count_sql)
    started = perf_counter()
    try:
        async with asyncio.TaskGroup() as group:
            group.create_task(worker("1", InboxSubscription.COMMAND))
            group.create_task(worker("1" if hot else "2", InboxSubscription.EVIDENCE))
            group.create_task(worker("1" if hot else "3", None))
    finally:
        elapsed = perf_counter() - started
        event.remove(migration_engine.sync_engine, "before_cursor_execute", count_sql)

    committed = len(durations) - counts["exhausted"]
    assert committed == counts["command"] + counts["evidence"] + counts["register"]
    async with migration_engine.connect() as conn:
        result = await conn.exec_driver_sql("""
            SELECT sum(revision), sum(applied_position - 100),
                (SELECT count(*) FROM inbox_processing_barriers),
                (SELECT count(*) FROM inbox_deliveries WHERE status = 'PROCESSED')
            FROM directory_progress
        """)
        assert result.one() == (
            committed,
            counts["command"],
            counts["register"],
            committed - counts["register"],
        )

    durations.sort()
    percentiles = " ".join(
        f"p{p}={durations[ceil(len(durations) * p / 100) - 1]:.3f}"
        for p in (50, 95, 99)
    )
    print(
        f"\nphase=guard strategy={strategy} hot={hot} committed={committed} "
        f"sql={counts['sql']} conflicts={counts['attempts'] - committed} "
        f"exhausted={counts['exhausted']} rate={committed / elapsed:.2f} {percentiles}",
        flush=True,
    )
