import asyncio
import os
from collections.abc import Iterator
from contextlib import AsyncExitStack
from dataclasses import dataclass
from time import monotonic
from typing import override
from uuid import UUID

import pytest
from asyncpg import Connection
from dishka import AsyncContainer
from sqlalchemy import event, func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.circuit_breaker.state import CircuitState
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.resilient import InboxCircuitBreaker
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.availability import DatabaseFailure, DatabaseFailureClassifier
from src.infra.db.exception import DatabaseConnectionTimeoutException
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.group_search import COMMAND
from tests.factories.inbox_pool import PoolProbe, deliver
from tests.fixtures.member_isolation import isolated_events
from tests.fixtures.sql_cluster import (
    SqlCluster,
    start_proxy,
    stop_proxy,
    temporary_cluster,
)
from tests.ioc.database import engine_provider

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_POOL_RECOVERY") != "1",
        reason="Run with just load-crdb-pool-recovery",
    ),
]


@pytest.fixture(scope="module")
def recovery_cluster() -> Iterator[SqlCluster]:
    with temporary_cluster() as cluster:
        yield cluster


@pytest.fixture
def cockroach_url(recovery_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{recovery_cluster.port}/defaultdb"


async def ping(engine: AsyncEngine) -> int:
    async with engine.connect() as conn:
        return (await conn.execute(text("SELECT 1"))).scalar_one()


@dataclass(
    slots=True,
    kw_only=True,
)
class BlockedSetup(PoolProbe):
    identity: UUID
    limit: float
    mapped: bool = False
    blocked: bool = True

    @override
    async def read_status(self, connection: Connection) -> object:
        if not self.blocked:
            return await PoolProbe.read_status(self, connection)

        try:
            return await connection.fetchval(
                "SELECT $1::inbox_message_status FROM inbox_deliveries WHERE id=$2 FOR UPDATE",
                "PENDING",
                self.identity,
                timeout=self.limit,
            )
        except TimeoutError as error:
            if self.mapped:
                raise DatabaseConnectionTimeoutException() from error
            raise


@pytest.mark.parametrize("mode", ["timeout", "mapped", "cancel", "half_open"])
async def test_interrupted_setup(
    mode: str,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)
        identity = await session.scalar(select(InboxDeliveryModel.id))
        assert identity is not None

    probe = BlockedSetup(
        prepare=True,
        identity=identity,
        limit=8 if mode == "cancel" else 0.4,
        mapped=mode in ("mapped", "half_open"),
    )
    engine = probe.engine()
    breaker = await queue_request.get(InboxCircuitBreaker)

    async def check() -> int:
        return await ping(engine)

    try:
        async with asyncio.timeout(25), migration_engine.connect() as blocker:
            await blocker.execute(
                text("UPDATE inbox_deliveries SET status='PROCESSING' WHERE id=:id"),
                {"id": identity},
            )
            if mode == "half_open":
                for _ in range(breaker.settings.failure_threshold):
                    with pytest.raises(DatabaseConnectionTimeoutException):
                        await breaker.run(check)

                assert breaker.state == CircuitState.OPEN
                pause = await breaker.run(check)
                assert isinstance(pause, CircuitBreakerSkipped)
                await asyncio.sleep(pause.retry_after_seconds + 0.01)
                probe.limit = 8

            if mode in ("cancel", "half_open"):
                async with asyncio.TaskGroup() as group:
                    task = group.create_task(breaker.run(check))
                    async with migration_engine.connect() as observer:
                        while not await observer.scalar(
                            text("""
                            SELECT count(*) FROM crdb_internal.cluster_locks
                            WHERE database_name=current_database() AND table_name='inbox_deliveries' AND NOT granted
                        """)
                        ):
                            await observer.rollback()
                            await asyncio.sleep(0.02)

                    if mode == "half_open":
                        assert breaker.state == CircuitState.HALF_OPEN
                        assert isinstance(
                            await breaker.run(check), CircuitBreakerSkipped
                        )
                        assert breaker.probes == 1

                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
            else:
                for _ in range(breaker.settings.failure_threshold):
                    with pytest.raises(TimeoutError) as raised:
                        await breaker.run(check)
                    assert DatabaseFailureClassifier.classify(raised.value) == (
                        DatabaseFailure.UNAVAILABLE
                        if probe.mapped
                        else DatabaseFailure.QUERY_TIMEOUT
                    )

            assert probe.connections and all(c.is_closed() for c in probe.connections)
            assert not probe.setup
            print(
                f"phase=recovery_interrupt mode={mode} closed={len(probe.connections)} breaker={breaker.state}",
                flush=True,
            )
            if probe.mapped:
                assert breaker.state == CircuitState.OPEN
                skipped = await breaker.run(check)
                assert isinstance(skipped, CircuitBreakerSkipped)
                await asyncio.sleep(skipped.retry_after_seconds + 0.01)
            else:
                assert breaker.state == CircuitState.CLOSED

            await blocker.rollback()
            probe.blocked = False
            assert await breaker.run(check) == 1
            assert breaker.state == CircuitState.CLOSED
            if mode == "half_open":
                assert breaker.openings == 1 and breaker.probes == 2

            async with AsyncExitStack() as stack:
                for _ in range(3):
                    conn = await stack.enter_async_context(engine.connect())
                    assert await conn.scalar(text("SELECT 1")) == 1
                assert len(probe.setup) == 3
    finally:
        await engine.dispose()
    assert all(c.is_closed() for c in probe.connections)


async def open_breaker(app: AsyncContainer, engine: AsyncEngine) -> None:
    breaker = await app.get(InboxCircuitBreaker)
    for _ in range(breaker.settings.failure_threshold):
        with pytest.raises(Exception) as failed:
            await breaker.run(lambda: ping(engine))
        assert (
            DatabaseFailureClassifier.classify(failed.value)
            == DatabaseFailure.UNAVAILABLE
        )

    assert breaker.state == CircuitState.OPEN
    assert isinstance(await breaker.run(lambda: ping(engine)), CircuitBreakerSkipped)


async def resume(
    app: AsyncContainer, item: GuildMemberObservedIntegrationEvent, start: float
) -> tuple[float, int]:
    breaker = await app.get(InboxCircuitBreaker)
    retry = await app.get(TransactionRetry)
    result = await breaker.run(lambda: retry.run(lambda: deliver(app, item)))
    if isinstance(result, CircuitBreakerSkipped):
        await asyncio.sleep(result.retry_after_seconds)
        result = await breaker.run(lambda: retry.run(lambda: deliver(app, item)))

    assert not isinstance(result, CircuitBreakerSkipped)
    assert breaker.state == CircuitState.CLOSED
    return (monotonic() - start) * 1000, result[0]


async def test_replica_recovery(
    recovery_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    replicas = 6
    waves = 4
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    items = isolated_events(member_observed, guilds=replicas * waves)[::2]
    async with session.begin():
        for item in items:
            await inbox.add(item, subscription=COMMAND)

    attempts: list[float] = []

    engines: list[AsyncEngine] = []

    def attempted(dialect: object, *args: object) -> None:
        if any(engine.sync_engine.dialect is dialect for engine in engines):
            attempts.append(monotonic())

    probes = [PoolProbe(prepare=True) for _ in range(replicas)]
    samples: list[float] = []
    async with asyncio.timeout(240), AsyncExitStack() as stack:
        target = type(migration_engine.sync_engine.dialect)
        event.listen(target, "do_connect", attempted)
        stack.callback(event.remove, target, "do_connect", attempted)
        apps: list[AsyncContainer] = []
        for probe in probes:
            engine = probe.engine()
            stack.push_async_callback(engine.dispose)
            engines.append(engine)
            apps.append(
                await stack.enter_async_context(
                    create_container(engine_provider(engine))
                )
            )
            assert await ping(engine) == 1
            assert len(attempts) == len(engines)

        await migration_engine.dispose()
        for wave in range(waves):
            await asyncio.to_thread(stop_proxy, recovery_cluster)
            try:
                async with asyncio.TaskGroup() as group:
                    for app, engine in zip(apps, engines, strict=True):
                        group.create_task(open_breaker(app, engine))
            finally:
                restarting = monotonic()
                await asyncio.to_thread(start_proxy, recovery_cluster)

            attempts.clear()
            start = monotonic()
            async with asyncio.TaskGroup() as group:
                tasks = [
                    group.create_task(resume(app, items[wave * replicas + i], start))
                    for i, app in enumerate(apps)
                ]

            durations = [round(t.result()[0], 1) for t in tasks]
            samples.extend(durations)
            retries = sum(t.result()[1] > 50 for t in tasks)
            assert len(attempts) == replicas
            peak = max(
                sum(t <= other < t + 0.1 for other in attempts) for t in attempts
            )
            print(
                f"phase=recovery_wave wave={wave} restart_ms={(start - restarting) * 1000:.1f} attempts={len(attempts)} peak100={peak} retries={retries} total_ms={durations}",
                flush=True,
            )
            for app, probe in zip(apps, probes, strict=True):
                breaker = await app.get(InboxCircuitBreaker)
                assert breaker.openings == breaker.probes == wave + 1
                assert len(probe.setup) == wave + 2

    assert all(c.is_closed() for probe in probes for c in probe.connections)
    print(
        f"phase=recovery_summary n={len(samples)} p95={sorted(samples)[(95 * len(samples) - 1) // 100]}",
        flush=True,
    )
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
