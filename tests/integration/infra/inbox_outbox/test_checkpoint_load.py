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

    for fenced in (False, True, True, False):
        writer.fenced = fenced
        position = await writer.acquire()

        for index in range(110):
            events = batch(member_observed, position.offset, size)
            before = statements
            started = perf_counter()

            if handover:
                acquired = await writer.acquire()
                assert acquired.offset == position.offset
                assert acquired.epoch == position.epoch + int(fenced)
                position = acquired

            position = await writer.store(position, events)
            elapsed = perf_counter() - started
            total += size

            if index >= 10:
                samples[fenced].append(elapsed)
                calls[fenced] += statements - before
                retries[fenced] += writer.retries

            writer.retries = 0

    event.remove(migration_engine.sync_engine, "before_cursor_execute", count)

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert (await writer.read(session)).offset == 100 + total
        for model in (InboxMessageModel, InboxDeliveryModel):
            assert (
                await session.scalar(select(func.count()).select_from(model)) == total
            )

    for fenced, durations in samples.items():
        durations.sort()
        n = len(durations)
        assert n == 200
        print(
            f"\nphase=checkpoint size={size} handover={handover} fenced={fenced}"
            f" n={n} events_s={size * n / sum(durations):.1f}"
            f" p50_ms={durations[ceil(n * 0.50) - 1] * 1000:.3f}"
            f" p95_ms={durations[ceil(n * 0.95) - 1] * 1000:.3f}"
            f" p99_ms={durations[ceil(n * 0.99) - 1] * 1000:.3f}"
            f" sql_batch={calls[fenced] / n:.2f} retries={retries[fenced]}",
            flush=True,
        )
