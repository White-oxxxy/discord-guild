import asyncio
import os
from contextlib import AsyncExitStack
from dataclasses import replace
from pathlib import Path
from time import monotonic

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, func, select, text
from sqlalchemy.engine import AdaptedConnection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.candidates.models import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import member_update
from tests.fixtures.commands_connection import SetupTrace, configure_commands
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


async def deliver(
    app: AsyncContainer, item: GuildMemberObservedIntegrationEvent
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
                await session.execute(text(f"SET LOCAL statement_timeout='{limit}ms'"))

                try:
                    message = await processor._inbox.claim(candidate)
                except DBAPIError as error:
                    if limit != 50 or getattr(error.orig, "sqlstate", None) != "57014":
                        raise

                    await session.rollback()
                    continue

                assert message == item
                await session.execute(text("SET LOCAL statement_timeout='0'"))
                assert await processor._process_event(item) == MessageStatus.PROCESSED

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
    configure_commands(config_path)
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
    ] + [("overflow", 2), ("reuse", 0)] * 17

    items = [member_observed]
    for index in range(1, len(phases)):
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

    trace = SetupTrace()
    trace.attach(monkeypatch)
    samples: dict[str, list[float]] = {"new": [], "reuse": []}
    retries = 0
    connected = 0

    async with asyncio.timeout(150), create_container(process="commands") as app:
        engine = await app.get(AsyncEngine)

        @event.listens_for(engine.sync_engine, "connect")
        def prepared(dbapi: AdaptedConnection, _record: object) -> None:
            nonlocal connected
            connected += 1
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

                before = connected
                start = monotonic()
                limit = await deliver(app, item)
                elapsed = (monotonic() - start) * 1000
                created = connected - before

                assert created == int(phase != "reuse")
                samples["new" if created else "reuse"].append(elapsed)
                retries += int(limit > 50)

    assert len(trace.attempts) == connected == 21
    assert all(conn.is_closed() for conn in trace.attempts)

    for label, values in samples.items():
        p95 = sorted(values)[(len(values) * 95 - 1) // 100]
        print(
            f"phase=commands kind={label} n={len(values)} p95_ms={p95:.1f} retries_total={retries}",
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
