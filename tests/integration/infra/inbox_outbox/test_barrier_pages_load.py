import asyncio
import os
from collections.abc import Iterator
from dataclasses import replace
from math import ceil
from statistics import median
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.adapters import candidate_reader
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from tests.factories.barrier_guard import Guard, acquire, finish, prepare_progress
from tests.factories.barrier_queue import add_barriers, plan_tables
from tests.factories.observations import member_update
from tests.factories.page_workers import page_workers, race
from tests.fixtures.sql_cluster import temporary_cluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated page comparison"
    ),
]

COMMAND = InboxSubscription.COMMAND
BLOCKED = 144
SAMPLES = 20


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


async def plan(engine: AsyncEngine) -> list[str]:
    heads = candidate_reader._heads(COMMAND, ())
    newest = (heads.c.event_created_at.desc(), heads.c.id.desc())
    page = (
        select(
            heads,
            func.first_value(heads.c.event_created_at).over(order_by=newest),
            func.first_value(heads.c.id).over(order_by=newest),
        )
        .order_by(heads.c.event_created_at, heads.c.id)
        .limit(16)
    )

    return await plan_tables(engine, page)


@pytest.mark.parametrize("policy", ["baseline", "continue_once", "filter"])
async def test_page_contention(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    policy: str,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    item = member_observed
    row = InboxDeliveryModel

    async def enqueue(guild: int) -> None:
        nonlocal item
        item = replace(
            member_update(item),
            guild_id=str(guild),
            user_id=str(guild + 10000),
            source_key=f"session-1:{guild}",
            stream_position=101,
            action="add",
            roles=member_observed.roles,
        )
        await inbox.add(item, subscription=COMMAND)

    for start in range(1, BLOCKED + 1, 16):
        async with session.begin():
            for guild in range(start, start + 16):
                await enqueue(guild)

    delays: list[float] = []
    calls: list[int] = []
    pauses: list[int] = []

    async with page_workers(migration_engine, session, policy) as runners:
        empty = await plan(migration_engine)
        await add_barriers(migration_engine, 1, BLOCKED)
        full = await plan(migration_engine)
        print(f"\nphase=plan policy={policy} empty={empty} full={full}", flush=True)

        for sample in range(SAMPLES + 1):
            async with session.begin():
                await enqueue(BLOCKED + sample + 1)

            async with race(runners, policy) as trial:
                await trial.stop.wait()

            async with session.begin():
                assert (
                    await session.scalar(
                        select(row.status).where(row.event_id == item.event_id)
                    )
                    == MessageStatus.PROCESSED
                )

            if sample:
                delays.append(trial.elapsed * 1000)
                calls.append(trial.statements)
                pauses.append(trial.pauses)

        print(
            f"\nphase=tail policy={policy} n={len(delays)} p50={median(delays):.1f} "
            f"p95={sorted(delays)[ceil(len(delays) * 0.95) - 1]:.1f} max={max(delays):.1f} "
            f"sql_median={median(calls)} pauses_median={median(pauses)}",
            flush=True,
        )

        async with race(runners, policy) as trial:
            await asyncio.sleep(6)
            duration = perf_counter() - trial.started
            statements = trial.statements
            idle = trial.pauses
            assert not trial.stop.is_set()

            async with session.begin():
                revisions = await acquire(session, Guard.LOCK, str(BLOCKED))
                barrier = InboxProcessingBarrierModel
                await session.execute(
                    delete(barrier).where(barrier.scope_key == str(BLOCKED))
                )
                await finish(session, Guard.LOCK, revisions, advance=False)
            released = perf_counter()

        print(
            f"\nphase=blocked policy={policy} seconds={duration:.2f} sql={statements} "
            f"sql_s={statements / duration:.1f} pauses={idle} "
            f"resume_ms={(trial.started + trial.elapsed - released) * 1000:.1f}",
            flush=True,
        )

    async with session.begin():
        pending = await session.scalars(
            select(row.queue_key).where(
                row.status == MessageStatus.PENDING,
                row.failure_count == 0,
                row.next_attempt_at.is_(None),
            )
        )
        assert set(pending) == {str(guild) for guild in range(1, BLOCKED)}
        assert (
            await session.scalar(
                select(func.count())
                .select_from(row)
                .where(row.status == MessageStatus.PROCESSED)
            )
            == SAMPLES + 2
        )
