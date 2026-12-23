import asyncio
import os
from contextlib import AsyncExitStack
from dataclasses import dataclass, field, replace
from statistics import median
from time import monotonic

import pytest
from asyncpg import Connection, PostgresError
from dishka import AsyncContainer
from sqlalchemy import event, func, select, text
from sqlalchemy.engine import AdaptedConnection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.config_loader import load_config
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.settings import CockroachSettings
from tests.factories.group_search import COMMAND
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


@dataclass(
    slots=True,
    kw_only=True,
)
class PoolProbe:
    prepare: bool
    fail_once: bool = False
    connections: list[Connection] = field(default_factory=list)
    setup: list[float] = field(default_factory=list)
    sql: int = 0

    def count(self, *args: object) -> None:
        self.sql += 1

    def connect(self, dbapi: AdaptedConnection, record: object) -> None:
        connection: Connection = dbapi.driver_connection
        assert all(previous is not connection for previous in self.connections)
        self.connections.append(connection)
        if self.prepare:
            dbapi.run_async(self.initialize)

    async def initialize(self, connection: Connection) -> None:
        start = monotonic()
        try:
            if self.fail_once:
                self.fail_once = False
                await connection.fetchval(
                    "SELECT $1::missing_inbox_enum", "PENDING", timeout=2
                )
            result = await connection.fetchval(
                "SELECT $1::inbox_message_status", "PENDING", timeout=2
            )
            assert result == "PENDING"
            self.setup.append((monotonic() - start) * 1000)
        except BaseException:
            connection.terminate()
            raise

    def engine(self) -> AsyncEngine:
        settings = replace(
            load_config(CockroachSettings, "cockroach"), pool_size=2, max_overflow=1
        )
        engine = CockroachEngineFactory(_settings=settings).create()
        event.listen(engine.sync_engine, "connect", self.connect)
        event.listen(engine.sync_engine, "before_cursor_execute", self.count)
        return engine


async def deliver(
    app: AsyncContainer,
    item: GuildMemberObservedIntegrationEvent,
) -> tuple[int, float]:
    candidate = InboxCandidate(
        subscription=COMMAND,
        source_context=item.source_context,
        aggregate_type=item.aggregate_type,
        queue_key=item.guild_id,
    )
    for limit in (50, 300):
        async with app() as scope:
            session = await scope.get(AsyncSession)
            processor = await scope.get(InboxProcessor)
            async with session.begin():
                await session.execute(text(f"SET LOCAL statement_timeout='{limit}ms'"))
                start = monotonic()
                try:
                    message = await processor._inbox.claim(candidate)
                except DBAPIError as error:
                    if limit != 50 or getattr(error.orig, "sqlstate", None) != "57014":
                        raise
                    await session.rollback()
                    continue

                elapsed = (monotonic() - start) * 1000
                assert message is not None
                assert message == item
                await session.execute(text("SET LOCAL statement_timeout='0'"))
                assert (
                    await processor._process_event(message) == MessageStatus.PROCESSED
                )
            return limit, elapsed

    pytest.fail("No delivery committed")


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
