import asyncio
import os
from contextlib import AsyncExitStack
from statistics import median
from time import monotonic

import pytest
from asyncpg import PostgresError
from dishka import AsyncContainer
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.group_search import COMMAND
from tests.factories.inbox_pool import PoolProbe, deliver
from tests.fixtures.member_isolation import isolated_events
from tests.fixtures.sql_cluster import SqlCluster, start_proxy, stop_proxy
from tests.ioc.database import engine_provider

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_POOL") != "1", reason="Run with just load-crdb-pool"
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


@pytest.mark.parametrize("prepare", [False, True])
async def test_pool_lifecycle(
    prepare: bool,
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    phases = [
        ("cold", 0),
        ("reuse", 0),
        ("reconnect", 0),
        ("reuse", 0),
        ("expand", 1),
        ("overflow", 2),
        ("reuse", 0),
    ]
    phases += [("overflow", 2), ("reuse", 0)] * 17
    items = isolated_events(member_observed, guilds=len(phases))[::2]
    async with session.begin():
        for item in items:
            await inbox.add(item, subscription=COMMAND)

    probe = PoolProbe(prepare=prepare)
    engine = probe.engine()
    samples: dict[str, list[float]] = {"new": [], "reuse": []}
    retries = 0
    try:
        async with (
            asyncio.timeout(150),
            create_container(engine_provider(engine)) as app,
        ):
            for index, ((phase, held), item) in enumerate(
                zip(phases, items, strict=True)
            ):
                if phase == "reconnect":
                    await migration_engine.dispose()
                    await asyncio.to_thread(stop_proxy, sql_cluster)
                    await asyncio.to_thread(start_proxy, sql_cluster)

                async with AsyncExitStack() as stack:
                    for _ in range(held):
                        await stack.enter_async_context(engine.connect())

                    before = len(probe.connections)
                    sql = probe.sql
                    start = monotonic()
                    limit, claim = await deliver(app, item)
                    elapsed = (monotonic() - start) * 1000
                    created = len(probe.connections) - before
                    cost = probe.setup[-1] if prepare and created else 0
                    statements = probe.sql - sql
                    retries += int(limit > 50)
                    samples["new" if created else "reuse"].append(elapsed)
                    print(
                        f"phase=pool prepare={prepare} n={index} stage={phase} created={created} setup_ms={cost:.1f} claim_ms={claim:.1f} total_ms={elapsed:.1f} limit={limit} sql={statements}",
                        flush=True,
                    )
                    assert created == int(phase != "reuse")

        assert len(probe.setup) == (len(probe.connections) if prepare else 0)
        for label, values in samples.items():
            ordered = sorted(values)
            print(
                f"phase=pool_summary prepare={prepare} kind={label} n={len(values)} median={median(values):.1f} p95={ordered[(len(values) * 95 - 1) // 100]:.1f} retries_total={retries}",
                flush=True,
            )
    finally:
        await engine.dispose()
    assert all(conn.is_closed() for conn in probe.connections)

    async with session.begin():
        row = InboxDeliveryModel
        assert await session.scalar(
            select(func.count())
            .select_from(row)
            .where(row.status == MessageStatus.PROCESSED)
        ) == len(items)
        assert await session.scalar(select(func.sum(row.failure_count))) == 0
        assert set(await session.scalars(select(DomainEventModel.observation_id))) == {
            item.observation_id for item in items
        }
        assert await session.scalar(
            select(func.count()).select_from(OutboxMessageModel)
        ) == 5 * len(items)


async def test_failed_setup_releases_connection(queue_request: AsyncContainer) -> None:
    probe = PoolProbe(prepare=True, fail_once=True)
    engine = probe.engine()
    try:
        with pytest.raises(PostgresError):
            async with engine.connect():
                pytest.fail("Failed preparation reached checkout")

        assert len(probe.connections) == 1 and probe.connections[0].is_closed()
        async with engine.connect() as conn:
            assert await conn.scalar(text("SELECT 1")) == 1
        assert len(probe.connections) == 2 and len(probe.setup) == 1
    finally:
        await engine.dispose()
    assert all(conn.is_closed() for conn in probe.connections)
