import asyncio
import os
from contextvars import ContextVar
from dataclasses import replace
from pathlib import Path
from time import monotonic
from uuid import uuid4

import pytest
from asyncpg import Connection
from dishka import AsyncContainer
from sqlalchemy import event, func, select
from sqlalchemy.engine import AdaptedConnection
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.domain.event_store.base import AggregateType
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.fixtures.commands_connection import configure_commands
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


async def consume[T: InboxProcessor](
    app: AsyncContainer,
    processor: type[ResilientInboxProcessor[T]],
    subscription: InboxSubscription,
    fresh: ContextVar[bool],
    count: int,
    wave: int,
) -> None:
    for index in range(count + 1):
        fresh.set(False)
        start = monotonic()

        async with app() as request:
            handler = await request.get(processor)
            status = await handler.process_next(delay_ms=2000)

        elapsed = (monotonic() - start) * 1000
        assert status == (MessageStatus.PROCESSED if index < count else None)
        print(
            f"phase=parallel wave={wave} sub={subscription.value} n={index} fresh={int(fresh.get())} empty={int(status is None)} ms={elapsed:.3f}",
            flush=True,
        )


async def test_parallel_commands_and_evidence(
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
) -> None:
    configure_commands(config_path, pool_size=4, max_overflow=0)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    count = 24
    waves = 3
    observations = set()
    connections: list[Connection] = []
    fresh = ContextVar[bool]("fresh", default=False)

    async with asyncio.timeout(240), create_container(process="commands") as app:
        engine = await app.get(AsyncEngine)

        @event.listens_for(engine.sync_engine, "connect")
        def connected(dbapi: AdaptedConnection, _record: object) -> None:
            fresh.set(True)
            connections.append(dbapi.driver_connection)

        for wave in range(waves):
            async with session.begin():
                for index in range(count):
                    number = wave * count + index
                    identity = uuid4()
                    item = replace(
                        member_observed,
                        event_id=uuid4(),
                        aggregate_id=str(identity),
                        observation_id=identity,
                        guild_id=str(100 + number),
                        user_id=str(200 + number),
                        source_key=f"session-1:{number + 1}",
                        stream_position=1,
                        joined_at=member_observed.observed_at,
                    )
                    observations.add(identity)
                    await inbox.add(item, subscription=InboxSubscription.COMMAND)

            if wave:
                await migration_engine.dispose()
                await asyncio.to_thread(stop_proxy, sql_cluster)
                await asyncio.to_thread(start_proxy, sql_cluster)

            before = len(connections)
            async with asyncio.TaskGroup() as group:
                group.create_task(
                    consume(
                        app,
                        ResilientInboxProcessor[InboxProcessor],
                        InboxSubscription.COMMAND,
                        fresh,
                        count,
                        wave,
                    )
                )
                group.create_task(
                    consume(
                        app,
                        ResilientInboxProcessor[EvidenceInboxProcessor],
                        InboxSubscription.EVIDENCE,
                        fresh,
                        count,
                        wave,
                    )
                )

            assert 1 <= len(connections) - before <= 4

    assert all(conn.is_closed() for conn in connections)

    async with session.begin():
        deliveries = (await session.scalars(select(InboxDeliveryModel))).all()
        assert len(deliveries) == 2 * len(observations)
        assert all(
            row.status == MessageStatus.PROCESSED and row.failure_count == 0
            for row in deliveries
        )

        receipts = (await session.scalars(select(DirectoryObservationModel))).all()
        assert len(receipts) == len(observations)
        assert {row.observation_id for row in receipts} == observations
        assert all(row.command_applied and row.evidence_delivery_id for row in receipts)
        for subscription in (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE):
            assert {
                row.event_id for row in deliveries if row.subscription == subscription
            } == {row.event_id for row in receipts}

        evidence = select(AggregateStreamModel).where(
            AggregateStreamModel.aggregate_type == AggregateType.MEMBER_EVIDENCE.value
        )
        streams = (await session.scalars(evidence)).all()
        assert len(streams) == len(observations)
        assert all(stream.current_version == 1 for stream in streams)
        assert (
            set(
                await session.scalars(
                    select(DomainEventModel.observation_id).where(
                        DomainEventModel.observation_id.is_not(None)
                    )
                )
            )
            == observations
        )
        assert await session.scalar(
            select(func.count()).select_from(OutboxMessageModel)
        ) == 5 * len(observations)
