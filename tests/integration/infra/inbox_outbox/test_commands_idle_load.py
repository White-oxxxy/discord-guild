import asyncio
import json
import os
from contextvars import ContextVar
from dataclasses import asdict, replace
from pathlib import Path
from time import monotonic
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.inbox_outbox.settings import InboxSettings
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.fixtures.commands_connection import configure_commands
from tests.fixtures.idle_poll import PollTiming, trace_polls
from tests.fixtures.sql_cluster import SqlCluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_COMMANDS_IDLE") != "1",
        reason="Run with just load-commands-idle",
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


async def consume[T: InboxProcessor](
    app: AsyncContainer,
    processor: type[ResilientInboxProcessor[T]],
    current: ContextVar[PollTiming],
    remaining: list[int],
    side: int,
    wave: int,
    minimum: int,
) -> None:
    settings = await app.get(InboxSettings)
    empty = 0
    conflicts = 0
    while empty < minimum or remaining[1 - side]:
        sample = PollTiming()
        token = current.set(sample)
        other = remaining[1 - side]
        start = monotonic()
        try:
            async with app() as request:
                handler = await request.get(processor)
                status = await handler.process_next(delay_ms=settings.error_interval_ms)
        finally:
            current.reset(token)

        sample.total = monotonic() - start
        conflicts += sample.conflicts
        if remaining[side]:
            assert status == MessageStatus.PROCESSED
            remaining[side] -= 1
            continue

        assert status is None
        values = {
            k: round(v * 1000, 4) if isinstance(v, float) else v
            for k, v in asdict(sample).items()
        }
        print(
            f"phase=idle wave={wave} sub={side} index={empty} remaining={other} ms={json.dumps(values)}",
            flush=True,
        )
        empty += 1
        if empty < minimum or remaining[1 - side]:
            await asyncio.sleep(settings.idle_interval_ms / 1000)

    print(f"phase=done wave={wave} sub={side} conflicts={conflicts}", flush=True)


async def test_empty_polls(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure_commands(config_path, pool_size=4, max_overflow=0)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    observations = set()
    counts = [(0, 0), (96, 0)] + [(24, 24), (8, 8), (24, 24)] * 6 + [(96, 0), (0, 0)]

    async with asyncio.timeout(480), create_container(process="commands") as app:
        engine = await app.get(AsyncEngine)
        current = trace_polls(engine, monkeypatch)

        for wave, (commands, evidence) in enumerate(counts):
            async with session.begin():
                for index in range(commands):
                    identity = uuid4()
                    number = len(observations) + 1
                    item = replace(
                        member_observed,
                        event_id=uuid4(),
                        aggregate_id=str(identity),
                        observation_id=identity,
                        guild_id=str(100 + number),
                        user_id=str(200 + number),
                        source_key=f"session-1:{number}",
                        stream_position=1,
                        joined_at=member_observed.observed_at
                        if index < evidence
                        else None,
                    )
                    observations.add(identity)
                    await inbox.add(item, subscription=InboxSubscription.COMMAND)

            remaining = [commands, evidence]
            minimum = 20 if not commands else 2
            print(
                f"phase=wave n={wave} commands={commands} evidence={evidence}",
                flush=True,
            )
            async with asyncio.TaskGroup() as group:
                group.create_task(
                    consume(
                        app,
                        ResilientInboxProcessor[InboxProcessor],
                        current,
                        remaining,
                        0,
                        wave,
                        minimum,
                    )
                )
                group.create_task(
                    consume(
                        app,
                        ResilientInboxProcessor[EvidenceInboxProcessor],
                        current,
                        remaining,
                        1,
                        wave,
                        minimum,
                    )
                )

            assert remaining == [0, 0]

    async with session.begin():
        deliveries = (await session.scalars(select(InboxDeliveryModel))).all()
        assert len(deliveries) == sum(a + b for a, b in counts)
        assert all(
            row.status == MessageStatus.PROCESSED and row.failure_count == 0
            for row in deliveries
        )
        receipts = (await session.scalars(select(DirectoryObservationModel))).all()
        assert len(receipts) == len(observations)
        assert {row.observation_id for row in receipts} == observations
        assert all(row.command_applied for row in receipts)
