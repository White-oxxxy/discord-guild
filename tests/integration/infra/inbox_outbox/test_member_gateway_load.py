import asyncio
import os
from collections import Counter
from dataclasses import replace
from time import monotonic
from typing import Literal
from uuid import UUID

import pytest
from asyncpg import Connection, ConnectionDoesNotExistError
from dishka import AsyncContainer
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.domain.event.member import GuildMemberProfileChangedDomainEvent
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    ObservedMemberProfile,
    ObservedProfileText,
)
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.settings import CockroachSettings
from tests.factories.observations import member_update
from tests.fixtures.sql_cluster import SqlCluster
from tests.fixtures.sql_outage import delayed_sql_responses, unavailable_sql_port
from tests.ioc.database import engine_provider, inbox_settings

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_MEMBER") != "1", reason="Run with just load-crdb-member"
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


async def _verify_history(
    session: AsyncSession, events: list[GuildMemberObservedIntegrationEvent]
) -> None:
    async with session.begin():
        deliveries = (await session.scalars(select(InboxDeliveryModel))).all()
        assert len(deliveries) == len(events)
        assert {row.event_id for row in deliveries} == {
            item.event_id for item in events
        }
        assert len({row.queue_key for row in deliveries}) == 1
        assert all(
            row.status == MessageStatus.PROCESSED and row.failure_count == 0
            for row in deliveries
        )

        changes = (
            await session.scalars(
                select(DomainEventModel)
                .where(
                    DomainEventModel.event_type
                    == GuildMemberProfileChangedDomainEvent.event_name
                )
                .order_by(DomainEventModel.aggregate_version)
            )
        ).all()
        assert [row.observation_id for row in changes] == [
            item.observation_id for item in events
        ]
        assert len({row.aggregate_id for row in changes}) == 1
        snapshots = (
            await session.scalars(
                select(OutboxMessageModel)
                .where(OutboxMessageModel.event_type == "guild.member.snapshot")
                .order_by(OutboxMessageModel.aggregate_version)
            )
        ).all()
        assert [row.aggregate_version for row in snapshots] == [
            row.aggregate_version for row in changes
        ]
        assert [row.payload["nickname"] for row in snapshots] == [
            "Alice",
            *[f"member-{i}" for i in range(1, len(events))],
        ]
        assert (
            await session.scalar(select(func.count(OutboxMessageModel.id)))
            == len(events) + 4
        )


@pytest.mark.parametrize("fault", ["short", "slow", "drop", "stall"])
async def test_member_gateway(
    fault: Literal["short", "slow", "drop", "stall"],
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    events = [member_observed]
    for i in range(1, 24):
        events.append(
            replace(
                member_update(events[-1]),
                member_profile=ObservedMemberProfile(
                    nickname=ObservedProfileText(value=f"member-{i}")
                ),
            )
        )

    async with session.begin():
        for item in events:
            await inbox.add(item, subscription=InboxSubscription.COMMAND)

    target = events[9].event_id
    mark = SQLAlchemyInboxAdapter.mark_as_processed
    execute = Connection.execute
    selected: object | None = None
    gateway = ""
    attempts: Counter[UUID] = Counter()
    finished = asyncio.Event()
    outcome = ""

    async def identify(
        self: SQLAlchemyInboxAdapter, event_id: UUID, *, subscription: InboxSubscription
    ) -> None:
        nonlocal selected, gateway
        await mark(self, event_id, subscription=subscription)
        attempts[event_id] += 1
        if event_id != target or attempts[event_id] != 1:
            return

        gateway = str(
            await self._session.scalar(
                text(
                    "SELECT split_part(address, ':', 1) FROM crdb_internal.gossip_nodes "
                    "WHERE node_id = crdb_internal.node_id()"
                )
            )
        )
        connection = await self._session.connection()
        selected = (await connection.get_raw_connection()).driver_connection

    async def inject(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal selected, outcome
        if connection is not selected or query != "COMMIT;":
            return await execute(connection, query, *args, timeout=timeout)

        selected = None
        start = monotonic()
        try:
            with (
                unavailable_sql_port(sql_cluster, host=gateway, mode=fault)
                if fault in ("drop", "stall")
                else delayed_sql_responses(
                    sql_cluster, gateway, 1300 if fault == "short" else 4500
                )
            ):
                outcome = await execute(connection, query, *args, timeout=timeout)
                return outcome
        except (ConnectionDoesNotExistError, ConnectionError, TimeoutError) as error:
            outcome = type(error).__name__
            raise
        finally:
            print(
                f"phase=member_commit fault={fault} host={gateway} outcome={outcome} seconds={monotonic() - start:.3f}",
                flush=True,
            )
            finished.set()

    monkeypatch.setattr(SQLAlchemyInboxAdapter, "mark_as_processed", identify)
    monkeypatch.setattr(Connection, "execute", inject)
    settings = CockroachSettings(
        host="127.0.0.1",
        database=str(migration_engine.url.database),
        user="root",
        port=sql_cluster.port,
    )
    stop = asyncio.Event()
    barrier = asyncio.Barrier(3)

    async def run() -> None:
        engine = CockroachEngineFactory(_settings=settings).create()
        try:
            async with create_container(engine_provider(engine)) as app:
                await barrier.wait()
                await InboxRunner(app=app, settings=inbox_settings()).run(stop)
        finally:
            await engine.dispose()

    async with asyncio.timeout(120), asyncio.TaskGroup() as group:
        for _ in range(3):
            group.create_task(run())
        await finished.wait()
        await migration_engine.dispose()
        start = monotonic()
        while True:
            async with session.begin():
                completed = await session.scalar(
                    select(func.count(InboxDeliveryModel.id)).where(
                        InboxDeliveryModel.status == MessageStatus.PROCESSED
                    )
                )
            if completed == len(events):
                break
            await asyncio.sleep(0.1)
        stop.set()

    print(
        f"phase=member_drain fault={fault} deliveries={completed} attempts={attempts[target]} total={attempts.total()} seconds={monotonic() - start:.3f}",
        flush=True,
    )
    assert (outcome == "COMMIT") == (fault in ("short", "slow"))
    assert outcome
    assert attempts[target] == (2 if fault == "drop" else 1)
    await _verify_history(session, events)
