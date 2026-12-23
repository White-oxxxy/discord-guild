import asyncio
import os
from dataclasses import replace
from pathlib import Path
from time import perf_counter
from typing import Literal
from uuid import UUID

import pytest
from asyncpg import Connection, ConnectionDoesNotExistError
from dishka import AsyncContainer
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.settings import CockroachSettings
from tests.factories.observations import member_update
from tests.fixtures.probe_cost import select_probe
from tests.fixtures.sql_cluster import SqlCluster, stop_gateway
from tests.fixtures.sql_outage import delayed_sql_responses, unavailable_sql_port
from tests.ioc.database import engine_provider, inbox_settings

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_SQL_GATEWAY_TEST") != "1",
        reason="Run with just load-sql-gateway",
    ),
]


@pytest.fixture(
    params=(
        [(True, True), (False, True), (True, False), (False, False)]
        if os.getenv("GUILD_CRDB_SESSIONS") == "1"
        else [None]
    ),
)
def session_case(request: pytest.FixtureRequest) -> tuple[bool, bool] | None:
    return request.param


@pytest.fixture
def cockroach_url(
    sql_cluster: SqlCluster, tmp_path: Path, session_case: tuple[bool, bool] | None
) -> str:
    if session_case is not None:
        shutdown, delayed = session_case
        print(f"phase=commit_case shutdown={shutdown} delayed={delayed}", flush=True)
        select_probe(
            sql_cluster, tmp_path, "combined", check_timeout=1, shutdown=shutdown
        )

    if (
        os.getenv("GUILD_CRDB_PROBE_TIMEOUTS") == "1"
        or os.getenv("GUILD_CRDB_DELAY") == "1"
    ):
        select_probe(sql_cluster, tmp_path, "combined", check_timeout=1)

    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


@pytest.mark.parametrize(
    "committed, fault",
    [(False, "kill"), (True, "kill"), (False, "drop"), (True, "stall")],
)
async def test_gateway_loss_at_commit(
    committed: bool,
    session_case: tuple[bool, bool] | None,
    fault: Literal["kill", "drop", "stall"],
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    events = []
    item = member_observed

    async with session.begin():
        for i in range(24):
            item = replace(
                member_update(item),
                action="add",
                user_id=str(10000 + i),
                guild_id=str(20000 + i),
                roles=member_observed.roles,
                discord_profile=member_observed.discord_profile,
                member_profile=member_observed.member_profile,
            )
            events.append(item)
            await inbox.add(item, subscription=InboxSubscription.COMMAND)

    async with asyncio.timeout(90):
        while True:
            async with session.begin():
                under_replicated = await session.scalar(
                    text(
                        "SELECT count(*) FROM crdb_internal.ranges_no_leases "
                        "WHERE array_length(replicas, 1) < 3"
                    )
                )

            if under_replicated == 0:
                break

            await asyncio.sleep(1)

    settings = CockroachSettings(
        host="127.0.0.1",
        database=str(migration_engine.url.database),
        user="root",
        port=sql_cluster.port,
    )
    engine = CockroachEngineFactory(_settings=settings).create()
    target = events[9]
    gateway = ""
    interrupted = asyncio.Event()
    checked = asyncio.Event()
    stop = asyncio.Event()
    attempts = 0
    mark = SQLAlchemyInboxAdapter.mark_as_processed
    execute = Connection.execute
    selected: object | None = None

    async def disconnect() -> None:
        await asyncio.to_thread(stop_gateway, sql_cluster, gateway)
        interrupted.set()
        await checked.wait()

    async def lose_response(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal selected
        if connection is not selected or query != "COMMIT;":
            return await execute(connection, query, *args, timeout=timeout)

        selected = None
        if fault == "kill":
            await execute(connection, query, *args, timeout=timeout)
            await disconnect()
            raise ConnectionDoesNotExistError(
                "connection was closed in the middle of operation"
            )

        start = perf_counter()
        try:
            with (
                delayed_sql_responses(sql_cluster, gateway, 4500)
                if fault == "stall"
                and (
                    os.getenv("GUILD_CRDB_DELAY") == "1"
                    or (session_case is not None and session_case[1])
                )
                else unavailable_sql_port(sql_cluster, host=gateway, mode=fault)
            ):
                response = await execute(connection, query, *args, timeout=timeout)
        except (TimeoutError, ConnectionDoesNotExistError, ConnectionError) as error:
            print(
                f"phase=commit_{fault} error={type(error).__name__} elapsed={perf_counter() - start:.3f}",
                flush=True,
            )
            if session_case is not None:
                assert session_case != (False, True)
                assert isinstance(error, TimeoutError) == (not session_case[0])
            interrupted.set()
            await checked.wait()
            raise

        assert session_case == (False, True)
        print(
            f"phase=commit_delayed response={response} elapsed={perf_counter() - start:.3f}",
            flush=True,
        )
        interrupted.set()
        await checked.wait()
        return response

    async def interrupt(
        self: SQLAlchemyInboxAdapter, event_id: UUID, *, subscription: InboxSubscription
    ) -> None:
        nonlocal attempts, selected, gateway
        await mark(self, event_id, subscription=subscription)

        if event_id == target.event_id:
            attempts += 1

            if attempts != 1:
                return

            gateway = str(
                await self._session.scalar(
                    text(
                        "SELECT split_part(address, ':', 1) FROM crdb_internal.gossip_nodes "
                        "WHERE node_id = crdb_internal.node_id()"
                    )
                )
            )

            if committed or fault != "kill":
                connection = await self._session.connection()
                selected = (await connection.get_raw_connection()).driver_connection
            else:
                await disconnect()

    if committed or fault != "kill":
        monkeypatch.setattr(Connection, "execute", lose_response)

    monkeypatch.setattr(SQLAlchemyInboxAdapter, "mark_as_processed", interrupt)

    row = InboxDeliveryModel

    async def completed() -> set[UUID]:
        async with session.begin():
            return set(
                await session.scalars(
                    select(row.event_id).where(row.status == MessageStatus.PROCESSED)
                )
            )

    try:
        async with (
            asyncio.timeout(120),
            create_container(engine_provider(engine)) as app,
            asyncio.TaskGroup() as tasks,
        ):
            runner = InboxRunner(app=app, settings=inbox_settings())
            tasks.create_task(runner.run(stop))
            await interrupted.wait()
            await migration_engine.dispose()
            count = 10 if committed else 9
            assert await completed() == {item.event_id for item in events[:count]}

            async with session.begin():
                status = await session.scalar(
                    select(row.status).where(row.event_id == target.event_id)
                )
                assert status == (
                    MessageStatus.PROCESSED if committed else MessageStatus.PENDING
                )

                saved = await session.scalar(
                    select(DomainEventModel.event_id).where(
                        DomainEventModel.observation_id == target.observation_id
                    )
                )
                assert (saved is not None) == committed
                assert (
                    await session.scalar(select(func.count(OutboxMessageModel.id)))
                    == 5 * count
                )

            start = perf_counter()
            checked.set()

            while len(await completed()) < len(events):
                await asyncio.sleep(0.1)

            stop.set()
    finally:
        await engine.dispose()

    assert attempts == (1 if committed else 2)
    assert await completed() == {item.event_id for item in events}

    async with session.begin():
        assert await session.scalar(select(func.sum(row.failure_count))) == 0
        observations = await session.scalars(select(DomainEventModel.observation_id))
        assert set(observations) == {item.observation_id for item in events}
        assert await session.scalar(
            select(func.count(OutboxMessageModel.id))
        ) == 5 * len(events)

    print(
        f"phase=recovered_{fault} gateway={gateway} committed={committed} deliveries={len(events)} attempts={attempts} drain_s={perf_counter() - start:.2f}"
    )
