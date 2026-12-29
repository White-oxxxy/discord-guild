import os
from collections import Counter
from enum import StrEnum
from itertools import batched

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from taskiq import TaskiqMessage

from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.db.models.event_store import EventSequenceModel
from tests.factories.projection_discovery import Discovery, ProjectionExperiment
from tests.factories.projection_signals import ProjectionSignalPlan, preferred_order
from tests.factories.projection_sweep import ProjectionSweep, Visit
from tests.factories.taskiq_group import SignalGroup, signal_group

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_PROJECTION_SIGNALS") != "1"
    or bool(os.getenv("TEST_COCKROACH_URL")),
    reason="Explicit signal profile on temporary Kafka and CockroachDB only",
)


class Dispatch(StrEnum):
    SINGLE = "single"
    UNKEYED = "unkeyed"
    DIRECTED = "directed"
    ROTATED = "rotated"
    ADAPTIVE = "adaptive"
    WINDOW = "window"


async def run_wave(
    group: SignalGroup,
    sessions: async_sessionmaker[AsyncSession],
    plan: ProjectionSignalPlan,
    mode: Dispatch,
    guilds: list[str],
) -> None:
    sweep = ProjectionSweep(sessions=sessions)
    for batch in batched(guilds, 8):
        async with sessions.begin() as writer:
            for guild in batch:
                await sweep.queue.append(writer, guild)

        if mode in (Dispatch.ADAPTIVE, Dispatch.WINDOW):
            plan.committed(batch)

    match mode:
        case Dispatch.SINGLE:
            routes = (None,)
        case Dispatch.UNKEYED:
            routes = (None,) * group.partitions
        case Dispatch.DIRECTED | Dispatch.ROTATED:
            routes = tuple(range(group.partitions))
        case Dispatch.ADAPTIVE | Dispatch.WINDOW:
            routes = plan.take() or plan.heartbeat()

    processed: list[str] = []
    outcomes: Counter[Visit] = Counter()
    busy: set[int] = set()

    async def handle(index: int, message: TaskiqMessage) -> None:
        async with sessions.begin() as reader:
            keys = await sweep.queue.candidates(reader)

        if mode in (Dispatch.ROTATED, Dispatch.ADAPTIVE, Dispatch.WINDOW):
            keys = preferred_order(
                keys,
                message.labels["slot"],
                message.labels["width"],
                bounded=mode == Dispatch.WINDOW,
            )

        for guild in keys[:4]:
            result = await sweep.visit(guild)
            outcomes[result] += 1
            if result == Visit.ADVANCED:
                processed.append(guild)
                busy.add(index)

    ids = await group.send(group.topic, routes)
    workers = await group.receive(ids, handle)

    assert len(set(processed)) == len(processed)
    assert set(processed) <= set(guilds)
    assert bool(processed) == bool(guilds)

    if mode in (Dispatch.ADAPTIVE, Dispatch.WINDOW):
        assert (
            len(set(workers))
            == len(routes)
            == max(1, min(len(guilds), group.partitions))
        )

    async with sessions.begin() as reader:
        remaining = list(await reader.scalars(text("SELECT guild FROM ready")))
        assert set(remaining) == set(guilds) - set(processed)

    print(
        f"mode={mode} guilds={len(guilds)} signals={len(ids)} "
        f"workers={len(set(workers))} useful_workers={len(busy)} "
        f"advanced={len(processed)} skipped={outcomes[Visit.SKIPPED]} stale={outcomes[Visit.STALE]}",
        flush=True,
    )

    for guild in remaining:
        assert await sweep.visit(guild) == Visit.ADVANCED

    async with sessions.begin() as reader:
        assert await sweep.queue.candidates(reader) == []
        heads = await reader.execute(
            select(EventSequenceModel.sequence_key, EventSequenceModel.last_position)
        )
        checkpoints = await reader.execute(
            text("SELECT guild, applied FROM checkpoints")
        )
        assert dict(heads.all()) == dict(checkpoints.all())


async def test_projection_signal_cost(
    signal_settings: TaskiqKafkaSettings,
    migration_engine: AsyncEngine,
) -> None:
    await ProjectionExperiment(Discovery.TARGET).create(migration_engine)
    sessions = async_sessionmaker(migration_engine)
    plan = ProjectionSignalPlan(partitions=4, limit=4)

    async with signal_group(signal_settings, partitions=4, replicas=4) as group:
        for count in (0, 1, 2, 7, 16, 33):
            guilds = [str(100 + index) for index in range(count)]
            for mode in Dispatch:
                await run_wave(group, sessions, plan, mode, guilds)


async def test_periodic_sweep_recovers_after_partial_dispatch(
    signal_settings: TaskiqKafkaSettings,
    migration_engine: AsyncEngine,
) -> None:
    sessions = async_sessionmaker(migration_engine)
    sweep = ProjectionSweep(sessions=sessions)
    await sweep.queue.create(migration_engine)
    guilds = [str(100 + index) for index in range(33)]
    plan = ProjectionSignalPlan(partitions=4, limit=4)
    advanced = []

    for batch in batched(guilds, 8):
        async with sessions.begin() as writer:
            for guild in batch:
                await sweep.queue.append(writer, guild)

        plan.committed(batch)

    async def partial(_index: int, message: TaskiqMessage) -> None:
        slot = message.labels["slot"]
        if slot != 3:
            return

        async with sessions.begin() as reader:
            keys = await sweep.queue.candidates(reader)

        for guild in preferred_order(keys, slot, message.labels["width"], bounded=True)[
            :4
        ]:
            assert await sweep.visit(guild) == Visit.ADVANCED
            advanced.append(guild)

    async def periodic(_index: int, _message: TaskiqMessage) -> None:
        for _ in range(8):
            guild = await sweep.next_key()
            if guild is None:
                break

            if await sweep.visit(guild) == Visit.ADVANCED:
                advanced.append(guild)

    async with signal_group(signal_settings, partitions=4, replicas=4) as group:
        ids = await group.send(group.topic, plan.take())
        await group.receive(ids, partial)
        assert advanced == guilds[12:16]

        await group.scale_down(1)
        remaining = [guild for guild in guilds if guild not in advanced]
        async with sessions.begin() as owner:
            for guild in remaining[:16]:
                assert await sweep.queue.claim(owner, guild) == (0, 1)

            for _ in range(4):
                tick = await group.send(group.topic, plan.heartbeat())
                await group.receive(tick, periodic)

            assert advanced[4:] == remaining[16:]

        for _ in range(4):
            tick = await group.send(group.topic, plan.heartbeat())
            await group.receive(tick, periodic)

    assert sorted(advanced) == guilds
    async with sessions.begin() as reader:
        assert await sweep.queue.candidates(reader) == []
        assert await reader.scalar(text("SELECT sum(applied) FROM checkpoints")) == 33
