import asyncio
import json
import os
from contextlib import AsyncExitStack
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from time import monotonic
from typing import Any

import pytest
from asyncpg import Connection
from dishka import AsyncContainer
from sqlalchemy import event, func, select, text
from sqlalchemy.engine import AdaptedConnection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import member_update
from tests.fixtures.commands_connection import SetupTrace, configure_commands
from tests.fixtures.commands_sql import CommandSqlTrace
from tests.fixtures.sql_cluster import SqlCluster, start_proxy, stop_proxy

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_COMMANDS_CONNECTION") != "1",
        reason="Run with just load-commands-connection",
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


@dataclass(
    slots=True,
    kw_only=True,
)
class DeliveryTiming:
    checkout: float = 0
    transaction: float = 0
    connect: float = 0
    setup: float = 0
    failed_claim: float = 0
    rollback: float = 0
    claim: float = 0
    process: float = 0
    commit: float = 0
    other: float = 0
    total: float = 0


async def deliver(
    app: AsyncContainer,
    item: GuildMemberObservedIntegrationEvent,
    timing: DeliveryTiming,
    sql: CommandSqlTrace,
) -> int:
    candidate = InboxCandidate(
        subscription=InboxSubscription.COMMAND,
        source_context=item.source_context,
        aggregate_type=item.aggregate_type,
        queue_key=item.guild_id,
    )

    for limit in (50, 300):
        async with app() as scope:
            session = await scope.get(AsyncSession)
            processor = await scope.get(InboxProcessor)

            async with session.begin():
                checkout = monotonic()
                await session.connection()
                transaction = monotonic()
                timing.checkout += transaction - checkout
                await session.execute(text(f"SET LOCAL statement_timeout='{limit}ms'"))

                start = monotonic()
                try:
                    message = await processor._inbox.claim(candidate)
                except DBAPIError as error:
                    if limit != 50 or getattr(error.orig, "sqlstate", None) != "57014":
                        raise

                    timing.failed_claim = monotonic() - start
                    start = monotonic()
                    await session.rollback()
                    timing.rollback = monotonic() - start
                    continue

                timing.claim = monotonic() - start
                assert message == item
                await session.execute(text("SET LOCAL statement_timeout='0'"))
                sql.start()
                start = monotonic()
                assert await processor._process_event(item) == MessageStatus.PROCESSED
                timing.process = monotonic() - start
                sql.stop()
                start = monotonic()

            end = monotonic()
            timing.commit = end - start
            timing.transaction = end - transaction
            return limit

    pytest.fail("No delivery committed")


async def test_commands_pool_lifecycle(
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure_commands(config_path, pool_size=4, max_overflow=0)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    phases = [
        ("cold", 0),
        ("reuse", 0),
        ("reconnect", 0),
        ("reuse", 0),
        ("expand", 1),
        ("expand", 2),
        ("expand", 3),
    ] + [("reuse", 0)] * 8

    modes = (False, True, True, False) * 2
    for series, both in enumerate(modes):
        with monkeypatch.context() as scoped:
            await empty_polls(series, both, scoped)

    items = [member_observed]
    for index in range(1, len(phases) * len(modes)):
        items.append(
            replace(
                member_update(items[-1]),
                guild_id=str(11 + index),
                user_id=str(22 + index),
                action="add",
                roles=member_observed.roles,
                discord_profile=member_observed.discord_profile,
                member_profile=member_observed.member_profile,
            )
        )

    async with session.begin():
        for item in items:
            await inbox.add(item, subscription=InboxSubscription.COMMAND)

    for series, both in enumerate(modes):
        offset = series * len(phases)
        with monkeypatch.context() as scoped:
            await run_series(
                sql_cluster,
                migration_engine,
                scoped,
                series,
                both,
                phases,
                items[offset : offset + len(phases)],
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


async def empty_polls(
    series: int,
    both: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    trace = SetupTrace(both=both)
    trace.attach(monkeypatch)

    async with create_container(process="commands") as app:
        engine = await app.get(AsyncEngine)
        for index in range(5):
            if index:
                await engine.dispose()

            for fresh in (True, False):
                start = monotonic()
                async with app() as scope:
                    processor = await scope.get(ResilientInboxProcessor[InboxProcessor])
                    assert await processor.process_next(delay_ms=2000) is None

                elapsed = (monotonic() - start) * 1000
                assert len(trace.attempts) == index + 1
                print(
                    f"phase=empty series={series} both={int(both)} fresh={int(fresh)} ms={elapsed:.3f}",
                    flush=True,
                )

    assert all(conn.is_closed() for conn in trace.attempts)


async def run_series(
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    series: int,
    both: bool,
    phases: list[tuple[str, int]],
    items: list[GuildMemberObservedIntegrationEvent],
) -> None:
    trace = SetupTrace(both=both)
    trace.attach(monkeypatch)
    connected = 0
    connections: list[Connection] = []

    async with asyncio.timeout(150), create_container(process="commands") as app:
        engine = await app.get(AsyncEngine)

        sql = CommandSqlTrace()
        sql.attach(engine, monkeypatch)
        timing = DeliveryTiming()
        dialect = engine.sync_engine.dialect
        connect = dialect.connect

        def measured_connect(*args: Any, **kwargs: Any) -> Any:
            start = monotonic()
            connection = connect(*args, **kwargs)
            timing.connect += monotonic() - start
            return connection

        monkeypatch.setattr(dialect, "connect", measured_connect)

        @event.listens_for(engine.sync_engine, "connect")
        def prepared(dbapi: AdaptedConnection, _record: object) -> None:
            nonlocal connected
            connected += 1
            connections.append(dbapi.driver_connection)
            assert len(trace.attempts) == connected
            assert trace.attempts[-1] is dbapi.driver_connection

        for (phase, held), item in zip(phases, items, strict=True):
            if phase == "reconnect":
                await migration_engine.dispose()
                await asyncio.to_thread(stop_proxy, sql_cluster)
                await asyncio.to_thread(start_proxy, sql_cluster)

            async with AsyncExitStack() as stack:
                for _ in range(held):
                    await stack.enter_async_context(engine.connect())

                sql.lookups.clear()
                before = connected
                timing = DeliveryTiming()
                start = monotonic()
                limit = await deliver(app, item, timing, sql)
                elapsed = monotonic() - start
                created = connected - before

                assert created == int(phase != "reuse")
                if created:
                    timing.setup = trace.durations[-1]

                timing.other = elapsed - timing.checkout - timing.transaction
                assert timing.other >= 0
                timing.total = elapsed
                values = {k: round(v * 1000, 3) for k, v in asdict(timing).items()}
                assert sql.samples and 0 < sql.commit <= timing.commit
                assert sum(sample.seconds for sample in sql.samples) <= timing.process
                print(
                    f"phase=sql series={series} stage={phase} ms={json.dumps(sql.report())}",
                    flush=True,
                )
                print(
                    f"phase=delivery series={series} both={int(both)} stage={phase} limit={limit} ms={json.dumps(values)}",
                    flush=True,
                )

    assert connected == 5
    assert len(trace.attempts) == len(trace.durations) == connected
    assert all(conn.is_closed() for conn in connections)
