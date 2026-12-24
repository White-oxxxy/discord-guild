import os
from math import ceil
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from tests.factories.checkpoint import CheckpointWriter, batch

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated checkpoint comparison"
)


@pytest.mark.parametrize("size", [1, 10])
@pytest.mark.parametrize("handover", [False, True])
async def test_checkpoint_cost(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    size: int,
    handover: bool,
) -> None:
    await compare_writes(
        checkpoint_app,
        migration_engine,
        member_observed,
        size,
        handover=handover,
        compare_bulk=False,
    )


@pytest.mark.parametrize("size", [1, 10, 50])
async def test_batch_cost(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    size: int,
) -> None:
    await compare_writes(
        checkpoint_app,
        migration_engine,
        member_observed,
        size,
        handover=False,
        compare_bulk=True,
    )


async def compare_writes(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    size: int,
    *,
    handover: bool,
    compare_bulk: bool,
) -> None:
    statements = 0

    def count(*args: object) -> None:
        nonlocal statements
        statements += 1

    event.listen(migration_engine.sync_engine, "before_cursor_execute", count)

    samples: dict[bool, list[float]] = {False: [], True: []}
    calls = {False: 0, True: 0}
    retries = {False: 0, True: 0}
    total = 0

    writer = CheckpointWriter(app=checkpoint_app, fenced=False)

    for variant in (False, True, True, False):
        writer.fenced = compare_bulk or variant
        writer.bulk = compare_bulk and variant
        position = await writer.acquire()

        for index in range(110):
            events = batch(member_observed, position.offset, size)
            before = statements
            started = perf_counter()

            if handover:
                acquired = await writer.acquire()
                assert acquired.offset == position.offset
                assert acquired.epoch == position.epoch + int(writer.fenced)
                position = acquired

            position = await writer.store(position, events)
            elapsed = perf_counter() - started
            total += size

            if index >= 10:
                samples[variant].append(elapsed)
                calls[variant] += statements - before
                retries[variant] += writer.retries

            writer.retries = 0

    event.remove(migration_engine.sync_engine, "before_cursor_execute", count)

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert (await writer.read(session)).offset == 100 + total
        for model in (InboxMessageModel, InboxDeliveryModel):
            assert (
                await session.scalar(select(func.count()).select_from(model)) == total
            )

    for variant, durations in samples.items():
        durations.sort()
        n = len(durations)
        assert n == 200
        label = f"bulk={variant}" if compare_bulk else f"fenced={variant}"
        print(
            f"\nphase=checkpoint size={size} handover={handover} {label}"
            f" n={n} events_s={size * n / sum(durations):.1f}"
            f" p50_ms={durations[ceil(n * 0.50) - 1] * 1000:.3f}"
            f" p95_ms={durations[ceil(n * 0.95) - 1] * 1000:.3f}"
            f" p99_ms={durations[ceil(n * 0.99) - 1] * 1000:.3f}"
            f" sql_batch={calls[variant] / n:.2f} retries={retries[variant]}",
            flush=True,
        )
