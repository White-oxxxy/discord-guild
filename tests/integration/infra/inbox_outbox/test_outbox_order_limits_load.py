import asyncio
import os
from dataclasses import replace
from datetime import timedelta
from statistics import median
from time import perf_counter
from uuid import uuid4

import pytest
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.outbox_order import OutboxExperiment, WriteMode

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Explicit Outbox comparison only"
)


@pytest.mark.parametrize("blocked", [0, 16, 128, 512])
@pytest.mark.parametrize("locked", [False, True], ids=["failed", "locked"])
async def test_blocked_servers(
    migration_engine: AsyncEngine,
    outgoing: OutboxEventMapper,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
    blocked: int,
    locked: bool,
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=WriteMode.COMBINED)
    sessions = async_sessionmaker(migration_engine)
    ids = []
    events = []
    calls = 0

    def count(*args: object) -> None:
        nonlocal calls
        calls += 1

    async with sessions.begin() as writer:
        for index in range(blocked + 1):
            key = str(100 + index)
            head = outgoing.to_message(
                replace(
                    member_snapshot,
                    guild_id=key,
                    aggregate_id=str(uuid4()),
                    event_id=uuid4(),
                    membership_id=uuid4(),
                    accurate_at=member_snapshot.accurate_at + timedelta(seconds=index),
                )
            )
            ids.append(head.id)
            events.append(head.event_id)
            if not locked and index < blocked:
                head = replace(head, status=MessageStatus.FAILED)

            tail = replace(
                head, id=uuid4(), event_id=uuid4(), status=MessageStatus.PENDING
            )
            await queue.append(writer, key, [head, tail])

    async with sessions() as holder:
        if locked:
            rows = await holder.scalars(
                select(OutboxMessageModel.id)
                .where(OutboxMessageModel.id.in_(ids[:-1]))
                .with_for_update()
            )
            assert set(rows) == set(ids[:-1])

        for grouped in (False, True):
            durations = []
            event.listen(migration_engine.sync_engine, "before_cursor_execute", count)
            try:
                for _ in range(3):
                    async with sessions() as reader, asyncio.timeout(10):
                        calls = 0
                        start = perf_counter()
                        assert await queue.claim(reader, grouped=grouped) == events[-1]
                        durations.append((perf_counter() - start) * 1000)
                        assert calls == (2 if grouped else 17) * (blocked // 16) + (
                            3 if grouped else 2
                        )
            finally:
                event.remove(
                    migration_engine.sync_engine, "before_cursor_execute", count
                )

            print(
                f"blocked={blocked} locked={locked} grouped={grouped} calls={calls} median_ms={median(durations):.2f}"
            )
