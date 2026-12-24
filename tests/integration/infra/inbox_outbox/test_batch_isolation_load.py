import os
from collections import Counter
from dataclasses import replace
from math import ceil
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from tests.factories.batch_isolation import IsolationProbe, Strategy, observations
from tests.factories.checkpoint import CheckpointWriter, Position, batch
from tests.factories.inbox_batch import BatchConflict


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated isolation comparison"
)
@pytest.mark.parametrize("index", [0, 25, 49])
async def test_isolation_cost(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    index: int,
) -> None:
    writer = CheckpointWriter(app=checkpoint_app, fenced=True, bulk=True)
    seed = await writer.store(await writer.acquire(), [member_observed])
    conflict = replace(member_observed, user_id="99")
    strategies = list(Strategy)
    samples: dict[Strategy, list[float]] = {strategy: [] for strategy in strategies}
    calls: Counter[Strategy] = Counter()
    retries: Counter[Strategy] = Counter()
    attempts: Counter[Strategy] = Counter()
    statements = 0

    def count(*args: object) -> None:
        nonlocal statements
        statements += 1

    event.listen(migration_engine.sync_engine, "before_cursor_execute", count)
    rounds = 105

    try:
        for iteration in range(rounds):
            shift = iteration % len(strategies)
            order = strategies[shift:] + strategies[:shift]

            for slot, strategy in enumerate(order):
                offset = seed.offset + 50 * (iteration * len(order) + slot)
                async with migration_engine.begin() as connection:
                    epoch = await connection.scalar(
                        text("""
                        UPDATE checkpoint_probe
                        SET next_offset = :offset, ownership_epoch = ownership_epoch + 1
                        WHERE partition_id = 0 RETURNING ownership_epoch
                    """),
                        {"offset": offset},
                    )

                start = Position(offset=offset, epoch=epoch)
                events = batch(member_observed, offset, 50)
                events[index] = conflict
                items = observations(offset, events)
                probe = IsolationProbe(writer=writer)
                writer.retries = 0
                before = statements
                started = perf_counter()

                try:
                    end = await probe.run(start, items, strategy)
                except BatchConflict as error:
                    assert strategy == Strategy.REPLAY and error.index == index
                    end = start
                else:
                    assert strategy != Strategy.REPLAY

                elapsed = perf_counter() - started
                sql = statements - before
                assert end.offset == offset + (
                    0 if strategy == Strategy.REPLAY else index
                )

                if iteration >= 5:
                    samples[strategy].append(elapsed)
                    calls[strategy] += sql
                    retries[strategy] += writer.retries
                    attempts[strategy] += probe.attempts

                async with checkpoint_app() as scope:
                    session = await scope.get(AsyncSession)
                    assert await writer.read(session) == end

    finally:
        event.remove(migration_engine.sync_engine, "before_cursor_execute", count)

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        for model in (InboxMessageModel, InboxDeliveryModel):
            assert (
                await session.scalar(select(func.count()).select_from(model))
                == 1 + 2 * rounds * index
            )
        for model in (KafkaQuarantineModel, InboxProcessingBarrierModel):
            assert (
                await session.scalar(select(func.count()).select_from(model))
                == 2 * rounds
            )

    for strategy, durations in samples.items():
        durations.sort()
        n = len(durations)
        assert n == 100
        print(
            f"\nphase=isolation index={index} strategy={strategy.value} n={n}"
            f" p50_ms={durations[ceil(n * 0.50) - 1] * 1000:.3f}"
            f" p95_ms={durations[ceil(n * 0.95) - 1] * 1000:.3f}"
            f" p99_ms={durations[ceil(n * 0.99) - 1] * 1000:.3f}"
            f" sql={calls[strategy] / n:.2f} attempts={attempts[strategy] / n:.2f}"
            f" retries={retries[strategy]}",
            flush=True,
        )
