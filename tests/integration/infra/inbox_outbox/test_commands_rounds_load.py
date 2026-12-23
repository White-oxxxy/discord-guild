import asyncio
import json
import os
from collections import defaultdict
from contextvars import ContextVar
from dataclasses import replace
from datetime import timedelta
from itertools import permutations
from pathlib import Path
from statistics import median
from time import monotonic
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.fixtures.commands_connection import configure_commands
from tests.fixtures.idle_poll import PollTiming, trace_polls
from tests.fixtures.rounds import Mode, select_mode
from tests.fixtures.sql_cluster import SqlCluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_COMMANDS_ROUNDS") != "1",
        reason="Run with just load-commands-rounds",
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


def workload(
    template: GuildMemberObservedIntegrationEvent, wave: int, shape: str
) -> list[GuildMemberObservedIntegrationEvent]:
    items = []
    for depth in range(4):
        for group in range(24):
            if depth and not (
                (shape == "dense" and depth < 3)
                or (shape == "mixed" and group >= 16)
                or (shape == "locked" and group == 0 and depth == 1)
            ):
                continue

            identity = uuid4()
            number = wave * 100 + len(items)
            when = template.observed_at + timedelta(seconds=number)
            items.append(
                replace(
                    template,
                    event_id=uuid4(),
                    observation_id=identity,
                    aggregate_id=str(identity),
                    guild_id=str(1000 + wave * 24 + group),
                    user_id=str(10000 + number),
                    source_key=f"session-1:{number}",
                    stream_position=depth + 1,
                    accurate_at=when,
                    observed_at=when,
                    joined_at=when,
                )
            )

    return items


async def drain[T: InboxProcessor](
    app: AsyncContainer,
    processor: type[ResilientInboxProcessor[T]],
    current: ContextVar[PollTiming],
    delivered: ContextVar[UUID],
    expected: list[GuildMemberObservedIntegrationEvent],
) -> dict[str, float]:
    samples: list[PollTiming] = []
    order: list[UUID] = []
    groups = {item.event_id: item.guild_id for item in expected}
    empty: PollTiming | None = None
    started = monotonic()
    for index in range(len(expected) + 1):
        sample = PollTiming()
        token = current.set(sample)
        start = monotonic()
        try:
            async with app() as request:
                handler = await request.get(processor)
                status = await handler.process_next(delay_ms=2000)
        finally:
            current.reset(token)

        sample.total = (monotonic() - start) * 1000
        if index == len(expected):
            assert status is None
            empty = sample
            break

        assert status == MessageStatus.PROCESSED
        samples.append(sample)
        order.append(delivered.get())

    elapsed = monotonic() - started
    assert empty is not None
    assert set(order) == set(groups)
    positions: dict[str, list[int]] = defaultdict(list)
    by_id = {i.event_id: i.stream_position for i in expected}
    for identity in order:
        positions[groups[identity]].append(by_id[identity])
    assert all(seq == sorted(seq) for seq in positions.values())
    return dict(
        seconds=elapsed,
        first_all=max(
            order.index(i.event_id) + 1 for i in expected if i.stream_position == 1
        ),
        first=samples[0].total,
        median=median(s.total for s in samples),
        p95=sorted(s.total for s in samples)[(len(samples) * 95 - 1) // 100],
        sql=sum(s.statements for s in samples),
        misses=sum(s.misses for s in samples),
        conflicts=sum(s.conflicts for s in samples),
        empty=empty.total,
        empty_sql=empty.statements,
        empty_misses=empty.misses,
    )


async def test_rounds(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure_commands(config_path, pool_size=4, max_overflow=0)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    delivered = ContextVar[UUID]("delivered")
    original = InboxProcessor._process_event

    async def record(
        processor: InboxProcessor, item: BaseIntegrationEvent
    ) -> MessageStatus:
        delivered.set(item.event_id)
        return await original(processor, item)

    monkeypatch.setattr(InboxProcessor, "_process_event", record)
    modes: tuple[Mode, ...] = ("two", "one", "batch")
    observations = set()
    wave = 0

    async with asyncio.timeout(1500), create_container(process="commands") as app:
        engine = await app.get(AsyncEngine)
        current = trace_polls(engine, monkeypatch)
        selectors = await app.get(InboxSelectors)

        async def run(
            items: list[GuildMemberObservedIntegrationEvent],
        ) -> dict[str, object]:
            start = monotonic()
            async with asyncio.TaskGroup() as group:
                commands = group.create_task(
                    drain(
                        app,
                        ResilientInboxProcessor[InboxProcessor],
                        current,
                        delivered,
                        items,
                    )
                )
                evidence = group.create_task(
                    drain(
                        app,
                        ResilientInboxProcessor[EvidenceInboxProcessor],
                        current,
                        delivered,
                        items,
                    )
                )

            return {
                "wall": monotonic() - start,
                "c": commands.result(),
                "e": evidence.result(),
            }

        warmup = workload(member_observed, wave, "single")
        observations.update(i.observation_id for i in warmup)
        async with session.begin():
            for item in warmup:
                await inbox.add(item, subscription=InboxSubscription.COMMAND)
        await run(warmup)

        for repeat, ordering in enumerate(permutations(modes)):
            for shape in ("locked", "single", "mixed", "dense"):
                for mode in ordering:
                    wave += 1
                    items = workload(member_observed, wave, shape)
                    observations.update(i.observation_id for i in items)
                    async with session.begin():
                        for item in items:
                            await inbox.add(
                                item, subscription=InboxSubscription.COMMAND
                            )

                    with monkeypatch.context() as patch:
                        await select_mode(app, mode, patch)
                        print(
                            f"phase=start wave={wave} repeat={repeat} shape={shape} mode={mode}",
                            flush=True,
                        )
                        if shape == "locked":
                            async with migration_engine.connect() as blocker:
                                row = InboxDeliveryModel
                                ids = await blocker.scalars(
                                    select(row.id).where(
                                        row.event_id == items[0].event_id
                                    )
                                )
                                targets = set(ids)
                                assert len(targets) == 2
                                locked = await blocker.scalars(
                                    select(row.id)
                                    .where(row.id.in_(targets))
                                    .with_for_update()
                                )
                                assert set(locked) == targets
                                data = await run(items[1:-1])
                                await blocker.rollback()

                            data["resumed"] = await run([items[0], items[-1]])
                        else:
                            data = await run(items)

                    for selector in (selectors.command, selectors.evidence):
                        assert not selector.buffer
                    print(
                        f"phase=round repeat={repeat} shape={shape} mode={mode} data={json.dumps(data)}",
                        flush=True,
                    )

    async with session.begin():
        row = InboxDeliveryModel
        assert await session.scalar(select(func.count()).select_from(row)) == 2 * len(
            observations
        )
        assert await session.scalar(
            select(func.count())
            .select_from(row)
            .where(row.status == MessageStatus.PROCESSED, row.failure_count == 0)
        ) == 2 * len(observations)
        ids = await session.scalars(
            select(DirectoryObservationModel.observation_id).where(
                DirectoryObservationModel.command_applied,
                DirectoryObservationModel.evidence_delivery_id.is_not(None),
            )
        )
        assert set(ids) == observations
