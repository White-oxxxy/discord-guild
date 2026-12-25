import asyncio
import os
from dataclasses import replace
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from tests.factories.barrier_guard import prepare_progress
from tests.factories.guarded_processor import (
    DeliveryBlockedError,
    guarded_delivery,
    register_barrier,
)
from tests.fixtures.sql_cluster import SqlCluster, stop_gateway
from tests.ioc.database import engine_provider


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


@pytest.mark.migrated_queue
@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated gateway failure test"
)
async def test_gateway_loss_before_guard_commit(
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    processor = await queue_request.get(InboxProcessor)
    inbox = await queue_request.get(Inbox)
    async with session.begin():
        await inbox.add(
            replace(member_observed, stream_position=1),
            subscription=InboxSubscription.COMMAND,
        )
        await session.execute(
            text(
                "INSERT INTO directory_progress (guild_id, applied_position) VALUES ('11',0)"
            )
        )

    async with asyncio.timeout(90):
        while True:
            async with session.begin():
                under_replicated = await session.scalar(
                    text(
                        "SELECT count(*) FROM crdb_internal.ranges_no_leases WHERE array_length(replicas, 1) < 3"
                    )
                )
            if under_replicated == 0:
                break
            await asyncio.sleep(1)

    gateway = text("""
        SELECT split_part(address, ':', 1) FROM crdb_internal.gossip_nodes
        WHERE node_id = crdb_internal.node_id()
    """)
    killed = ""

    async def interrupt() -> None:
        nonlocal killed
        assert await session.scalar(text("SELECT count(*) FROM domain_events")) > 0
        assert await session.scalar(text("SELECT count(*) FROM outbox")) > 0
        assert (
            await session.scalar(text("SELECT revision FROM directory_progress")) == 1
        )
        node = str(await session.scalar(gateway))
        await asyncio.to_thread(stop_gateway, sql_cluster, node)
        killed = node
        await session.execute(text("SELECT 1"))

    async with asyncio.timeout(120):
        with pytest.raises((DBAPIError, ConnectionError)):
            await guarded_delivery(queue_request, processor, after_write=interrupt)
        assert killed
        started = perf_counter()
        await migration_engine.dispose()

        async with (
            create_container(engine_provider(migration_engine)) as app,
            app() as scope,
        ):
            other = await scope.get(AsyncSession)
            async with other.begin():
                replacement = await other.scalar(gateway)
                assert replacement and replacement != killed
                assert (
                    await other.scalar(text("SELECT revision FROM directory_progress"))
                    == 0
                )

            await TransactionRetry().run(lambda: register_barrier(scope))
            resumed = await scope.get(InboxProcessor)
            async with asyncio.timeout(15):
                with pytest.raises(DeliveryBlockedError):
                    while True:
                        assert await guarded_delivery(scope, resumed) is None
                        await asyncio.sleep(0.05)

            async with other.begin():
                assert (
                    await other.execute(
                        text(
                            "SELECT applied_position, revision FROM directory_progress"
                        )
                    )
                ).one() == (0, 1)
                assert (
                    await other.scalar(
                        text(
                            "SELECT count(*) FROM inbox_deliveries WHERE status='PENDING'"
                        )
                    )
                    == 1
                )
                assert (
                    await other.scalar(text("SELECT count(*) FROM domain_events")) == 0
                )
                assert await other.scalar(text("SELECT count(*) FROM outbox")) == 0

    print(
        f"\nphase=gateway killed={killed} replacement={replacement} recheck_ms={(perf_counter() - started) * 1000:.3f}",
        flush=True,
    )
