import asyncio
from dataclasses import replace
from functools import partial
from time import perf_counter
from typing import Literal, override

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.inbox_outbox.adapters import candidate_reader
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import prepare_progress
from tests.factories.barrier_inbox import barrier_processor, filtered_heads
from tests.factories.barrier_queue import add_barriers
from tests.factories.guild_barrier import GuildBarrierProbe
from tests.factories.observations import member_update
from tests.factories.page_workers import page_workers, race
from tests.ioc.database import engine_provider, inbox_settings

pytestmark = pytest.mark.migrated_queue


class PollStop(asyncio.Event):
    def __init__(self) -> None:
        super().__init__()
        self.delivered = False
        self.pauses = 0

    @override
    async def wait(self) -> Literal[True]:
        if self.delivered or self.pauses >= 3:
            self.set()
        else:
            self.pauses += 1
        return await super().wait()


@pytest.mark.parametrize(
    ("policy", "expected"), [("baseline", 2), ("continue_once", 1), ("filter", 0)]
)
async def test_page_budget_in_listener(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
    policy: str,
    expected: int,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    item = member_observed

    async with session.begin():
        for guild in ("1", "2", "3", "4"):
            item = replace(
                member_update(item),
                guild_id=guild,
                stream_position=101,
                action="add",
                roles=member_observed.roles,
            )
            await inbox.add(item, subscription=InboxSubscription.COMMAND)
    await add_barriers(migration_engine, 1, 3)

    if policy == "filter":
        probe = GuildBarrierProbe(session=session)
        monkeypatch.setattr(candidate_reader, "_heads", partial(filtered_heads, probe))

    settings = replace(
        inbox_settings(),
        idle_interval_ms=500,
        candidate_batch_size=1,
        max_candidate_batches=1,
    )
    stop = PollStop()
    results: list[MessageStatus | DeferralOutcome | CircuitBreakerSkipped | None] = []
    original = ResilientInboxProcessor.process_next
    statements = 0
    elapsed = 0.0

    def count(*args: object) -> None:
        nonlocal statements
        if not stop.delivered:
            statements += 1

    async def poll(
        self: ResilientInboxProcessor[InboxProcessor], *, delay_ms: int
    ) -> MessageStatus | DeferralOutcome | CircuitBreakerSkipped | None:
        nonlocal elapsed
        processor = barrier_processor(self._processor)
        processor.selector.buffer.settings = settings
        guarded = replace(self, _processor=processor)
        previous = processor.selector.cursor
        result = await original(guarded, delay_ms=delay_ms)
        current = processor.selector.cursor

        if (
            policy == "continue_once"
            and result is None
            and current is not None
            and current.after is not None
            and current != previous
            and not stop.is_set()
        ):
            result = await original(guarded, delay_ms=delay_ms)

        results.append(result)
        if result is MessageStatus.PROCESSED:
            elapsed = perf_counter() - started
            stop.delivered = True
        return result

    monkeypatch.setattr(ResilientInboxProcessor, "process_next", poll)
    async with create_container(engine_provider(migration_engine)) as app:
        runner = InboxRunner(app=app, settings=settings)
        event.listen(migration_engine.sync_engine, "before_cursor_execute", count)
        try:
            started = perf_counter()
            async with asyncio.timeout(30):
                await runner._listen(ResilientInboxProcessor[InboxProcessor], stop)
        finally:
            event.remove(migration_engine.sync_engine, "before_cursor_execute", count)

    assert stop.pauses == expected
    assert results == [None] * expected + [MessageStatus.PROCESSED, None]
    row = InboxDeliveryModel
    async with session.begin():
        assert list(
            await session.scalars(
                select(row.queue_key).where(row.status == MessageStatus.PROCESSED)
            )
        ) == ["4"]

    print(
        f"\nphase=pages policy={policy} sql={statements} pauses={stop.pauses} elapsed_ms={elapsed * 1000:.1f}",
        flush=True,
    )


async def test_competing_page_workers(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    item = member_observed

    async with session.begin():
        for guild in ("1", "2"):
            item = replace(
                member_update(item),
                guild_id=guild,
                stream_position=101,
                action="add",
                roles=member_observed.roles,
            )
            await inbox.add(item, subscription=InboxSubscription.COMMAND)
    await add_barriers(migration_engine, 1, 1)

    async with (
        page_workers(migration_engine, session, "filter") as runners,
        race(runners, "filter") as sample,
    ):
        await sample.stop.wait()

    assert sample.statements > 0
    row = InboxDeliveryModel
    async with session.begin():
        assert list(
            await session.scalars(
                select(row.queue_key).where(row.status == MessageStatus.PROCESSED)
            )
        ) == ["2"]
