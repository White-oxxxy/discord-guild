import asyncio
import os
from time import monotonic
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, select, text, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.fixtures.member_isolation import isolated_events
from tests.fixtures.sql_cluster import SqlCluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_INDEXES") != "1", reason="Run with just load-crdb-indexes"
    ),
]

type Query = tuple[str, tuple[object, ...]]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


async def _capture(
    session: AsyncSession, inbox: Inbox, candidate: InboxCandidate | None
) -> Query:
    queries: list[Query] = []

    def record(
        _connection: object,
        _cursor: object,
        sql: str,
        params: tuple[object, ...],
        *args: object,
    ) -> None:
        queries.append((sql, params))

    async with session.begin():
        connection = await session.connection()
        event.listen(
            connection.sync_connection, "before_cursor_execute", record, once=True
        )
        if candidate is None:
            await inbox.try_first(subscription=InboxSubscription.COMMAND)
        else:
            await inbox.claim(candidate)

        await session.rollback()

    inbox.reset_selection()
    sql, params = queries[0]
    assert "inbox_deliveries" in sql and "ORDER BY" in sql and "FOR UPDATE" not in sql
    return sql, params


async def _read(
    connection: AsyncConnection, query: Query, expected: UUID, started: asyncio.Event
) -> float:
    start = monotonic()
    started.set()
    result = await connection.exec_driver_sql(*query)
    elapsed = monotonic() - start
    assert result.scalar_one() == expected
    return elapsed


async def _measure(
    engine: AsyncEngine, queries: dict[str, Query], heads: dict[str, UUID], mode: str
) -> None:
    row = InboxDeliveryModel
    target = row.id == heads["first"]
    async with (
        engine.connect() as writer,
        engine.connect() as first,
        engine.connect() as same,
        engine.connect() as other,
        engine.connect() as observer,
    ):
        assert (
            await writer.scalar(select(row.status).where(target).with_for_update())
            == MessageStatus.PENDING
        )
        if mode != "lock":
            await writer.execute(
                update(row).where(target).values(status=MessageStatus.PROCESSING)
            )

        if mode == "processed":
            await writer.execute(
                update(row).where(target).values(status=MessageStatus.PROCESSED)
            )

        if mode == "key":
            await writer.execute(update(row).where(target).values(queue_key="99"))

        readers = {"first": first, "same": same, "other": other}
        started = {name: asyncio.Event() for name in readers}
        async with asyncio.TaskGroup() as group:
            tasks = {
                name: group.create_task(
                    _read(conn, queries[name], heads[name], started[name])
                )
                for name, conn in readers.items()
            }
            for signal in started.values():
                await signal.wait()

            start = monotonic()
            await asyncio.sleep(0.75)
            locks = await observer.execute(
                text(
                    "SELECT * FROM crdb_internal.cluster_locks WHERE database_name = current_database() "
                    "AND table_name = 'inbox_deliveries' AND NOT granted"
                )
            )
            waiting = [lock.get("index_name") for lock in locks.mappings()]
            await asyncio.sleep(max(0, 2 - (monotonic() - start)))
            early = [name for name, task in tasks.items() if task.done()]
            elapsed = monotonic() - start
            await writer.rollback()

        durations = {name: round(task.result(), 4) for name, task in tasks.items()}
        print(
            f"phase=index_read mode={mode} hold={elapsed:.3f} early={early} waiting={waiting} seconds={durations}",
            flush=True,
        )


async def test_member_indexes(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    events = isolated_events(member_observed)
    row = InboxDeliveryModel
    state = select(
        row.id, row.event_id, row.queue_key, row.status, row.updated_at
    ).order_by(row.event_created_at, row.id)

    async with session.begin():
        for item in events:
            await inbox.add(item, subscription=InboxSubscription.COMMAND)

        initial = (await session.execute(state)).all()
        assert [item.event_id for item in initial] == [item.event_id for item in events]

    queries = {"first": await _capture(session, inbox, None)}
    heads = {"first": initial[0].id}
    for name, index in (("same", 0), ("other", 2)):
        item = events[index]
        candidate = InboxCandidate(
            subscription=InboxSubscription.COMMAND,
            source_context=item.source_context,
            aggregate_type=item.aggregate_type,
            queue_key=item.guild_id,
        )
        queries[name] = await _capture(session, inbox, candidate)
        heads[name] = initial[index].id

    async with migration_engine.connect() as connection:
        for name, (sql, params) in queries.items():
            plan = await connection.exec_driver_sql("EXPLAIN " + sql, params)
            print(
                f"phase=index_plan name={name} plan={' '.join(plan.scalars())}",
                flush=True,
            )

    async with asyncio.timeout(90):
        for mode in (
            "lock",
            "processing",
            "processed",
            "key",
            "key",
            "processed",
            "processing",
            "lock",
        ):
            await _measure(migration_engine, queries, heads, mode)
            async with session.begin():
                assert (await session.execute(state)).all() == initial
