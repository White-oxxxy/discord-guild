import asyncio
from dataclasses import replace
from unittest.mock import Mock, patch
from uuid import UUID

import pytest
from dishka import AsyncContainer
from prometheus_client import CollectorRegistry
from sqlalchemy import Connection, event, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import SessionTransaction

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.candidates.models import InboxCandidate
from src.infra.adapters.inbox_outbox.message import (
    InboxScanOutcome,
    InboxSubscription,
    MessageStatus,
)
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
from src.infra.adapters.metrics.inbox import create_inbox_metrics
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.observations import member_update

COMMAND = InboxSubscription.COMMAND


async def prepare(
    request: AsyncContainer,
    *items: GuildMemberObservedIntegrationEvent,
) -> ResilientInboxProcessor[InboxProcessor]:
    worker = await request.get(ResilientInboxProcessor[InboxProcessor])
    processor = worker._processor
    session = await request.get(AsyncSession)
    selector = processor.selector
    selector.buffer.settings = replace(
        selector.buffer.settings, candidate_scan_budget_ms=3000
    )
    async with session.begin():
        for item in items:
            await processor._inbox.add(item, subscription=COMMAND)

    selector.load(await selector.read(processor._reader, None))

    return worker


@pytest.mark.parametrize("expire", [True, False])
async def test_timeout_after_flush_skips_only_one_group(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    expire: bool,
) -> None:
    following = member_update(member_observed)
    other = replace(member_update(following), guild_id="99")
    worker = await prepare(queue_request, member_observed, following, other)
    processor = worker._processor
    session = await queue_request.get(AsyncSession)
    inbox = processor._inbox
    assert isinstance(inbox, SQLAlchemyInboxAdapter)
    original = inbox._claim_candidate
    handled: list[UUID] = []
    registry = CollectorRegistry()
    buffer = processor.selector.buffer
    buffer.metrics = create_inbox_metrics(registry)[COMMAND]
    now = buffer.clock()
    buffer.clock = lambda: now

    async def slow(candidate: InboxCandidate) -> BaseIntegrationEvent | None:
        nonlocal now
        result = await original(candidate)
        if candidate.queue_key == member_observed.guild_id:
            assert inbox.has_selection
            if expire:
                now += 2
            await session.execute(text("SELECT pg_sleep(1)"))

        return result

    async def record(item: BaseIntegrationEvent) -> None:
        handled.append(item.event_id)

    processor._handle = record

    with patch.object(inbox, "_claim_candidate", slow):
        assert await worker.process_next(delay_ms=2000) is MessageStatus.PROCESSED

    assert handled == [other.event_id]
    assert (
        registry.get_sample_value(
            "discord_guild_inbox_candidate_timeouts_total", {"subscription": "command"}
        )
        == 1
    )

    row = InboxDeliveryModel
    async with session.begin():
        rows = await session.execute(
            select(row.status, row.failure_count, row.next_attempt_at).where(
                row.subscription == COMMAND, row.queue_key == member_observed.guild_id
            )
        )
        assert rows.all() == [(MessageStatus.PENDING, 0, None)] * 2

    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await processor.process_next() is None
    assert handled == [other.event_id, member_observed.event_id, following.event_id]


async def test_exhausted_claims_are_distinct_from_empty(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    other = replace(member_update(member_observed), guild_id="99")
    worker = await prepare(queue_request, member_observed, other)
    processor = worker._processor
    session = await queue_request.get(AsyncSession)
    registry = CollectorRegistry()
    processor.selector.buffer.metrics = create_inbox_metrics(registry)[COMMAND]
    handled: list[UUID] = []

    async def slow(candidate: InboxCandidate) -> None:
        await session.execute(text("SELECT pg_sleep(1)"))

    async def record(item: BaseIntegrationEvent) -> None:
        handled.append(item.event_id)

    processor._handle = record

    with patch.object(processor._inbox, "_claim_candidate", slow):
        assert (
            await worker.process_next(delay_ms=2000) is InboxScanOutcome.CLAIM_TIMEOUT
        )

    assert not handled
    assert not processor._inbox.has_selection
    assert not session.in_transaction()
    assert (
        registry.get_sample_value(
            "discord_guild_inbox_candidate_timeouts_total", {"subscription": "command"}
        )
        == 2
    )

    for outcome in ("claim_timeout", "empty", "error", "deferred"):
        assert registry.get_sample_value(
            "discord_guild_inbox_polls_total",
            {"subscription": "command", "outcome": outcome},
        ) == int(outcome == "claim_timeout")

    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await processor.process_next() is MessageStatus.PROCESSED
    assert handled == [member_observed.event_id, other.event_id]


@pytest.mark.parametrize("previous", [0, 100, 800])
async def test_handler_sees_original_timeout(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    previous: int,
) -> None:
    worker = await prepare(queue_request, member_observed)
    processor = worker._processor
    session = await queue_request.get(AsyncSession)
    inbox = processor._inbox
    assert isinstance(inbox, SQLAlchemyInboxAdapter)
    original = inbox._claim_candidate
    observed: list[int] = []

    def configure(
        _session: object, transaction: SessionTransaction, connection: Connection
    ) -> None:
        if not transaction.nested:
            connection.exec_driver_sql(f"SET LOCAL statement_timeout = '{previous}ms'")

    async def claim(candidate: InboxCandidate) -> BaseIntegrationEvent | None:
        observed.append(
            int((await session.execute(text("SHOW statement_timeout"))).scalar_one())
        )
        return await original(candidate)

    async def record(item: BaseIntegrationEvent) -> None:
        observed.append(
            int((await session.execute(text("SHOW statement_timeout"))).scalar_one())
        )
        if previous != 100:
            await session.execute(text("SELECT pg_sleep(0.25)"))

    processor._handle = record
    event.listen(session.sync_session, "after_begin", configure)
    try:
        with patch.object(inbox, "_claim_candidate", claim):
            assert await processor.process_next() is MessageStatus.PROCESSED
    finally:
        event.remove(session.sync_session, "after_begin", configure)

    assert observed == [100 if previous == 100 else 150, previous]


async def test_cancel_during_claim_does_not_defer(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    worker = await prepare(queue_request, member_observed)
    processor = worker._processor
    inbox = processor._inbox
    assert isinstance(inbox, SQLAlchemyInboxAdapter)
    original = inbox._claim_candidate
    entered = asyncio.Event()

    async def pause(candidate: InboxCandidate) -> None:
        await original(candidate)
        entered.set()
        await asyncio.Event().wait()

    with patch.object(inbox, "_claim_candidate", pause):
        async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            task = tasks.create_task(worker.process_next(delay_ms=2000))
            await entered.wait()
            task.cancel()

    assert task.cancelled()
    assert not inbox.has_selection
    assert processor.selector.first() is None
    session = await queue_request.get(AsyncSession)
    assert not session.in_transaction()

    async with session.begin():
        row = InboxDeliveryModel
        result = await session.execute(
            select(row.status, row.failure_count, row.next_attempt_at).where(
                row.subscription == COMMAND
            )
        )
        assert result.one() == (MessageStatus.PENDING, 0, None)


@pytest.mark.parametrize("invalidated", [False, True])
async def test_other_cancellations_do_not_skip_or_defer(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    invalidated: bool,
) -> None:
    worker = await prepare(queue_request, member_observed)
    processor = worker._processor
    inbox = processor._inbox
    assert isinstance(inbox, SQLAlchemyInboxAdapter)
    original = inbox._claim_candidate
    cause = Mock(sqlstate="57014")
    cause.__cause__ = Mock()
    cause.__cause__.message = (
        "query execution canceled due to statement timeout"
        if invalidated
        else "query execution canceled"
    )
    failure = DBAPIError(None, None, cause, connection_invalidated=invalidated)

    async def cancel(candidate: InboxCandidate) -> None:
        await original(candidate)
        raise failure

    with (
        patch.object(inbox, "_claim_candidate", cancel),
        patch.object(inbox, "defer_selected") as defer,
        pytest.raises(DBAPIError) as raised,
    ):
        await worker.process_next(delay_ms=2000)

    assert raised.value is failure
    defer.assert_not_awaited()
    assert not inbox.has_selection
    assert processor.selector.first() is None


async def test_budget_preserves_next_group_after_timeout(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    other = replace(member_update(member_observed), guild_id="99")
    worker = await prepare(queue_request, member_observed, other)
    processor = worker._processor
    session = await queue_request.get(AsyncSession)
    now = 0.0
    handled: list[UUID] = []

    async def slow(candidate: InboxCandidate) -> None:
        nonlocal now
        now += 4
        await session.execute(text("SELECT pg_sleep(1)"))

    async def record(item: BaseIntegrationEvent) -> None:
        handled.append(item.event_id)

    processor._handle = record

    with (
        patch(
            "src.infra.adapters.inbox_outbox.processors.inbox.monotonic", lambda: now
        ),
        patch.object(processor._inbox, "_claim_candidate", slow),
    ):
        assert (
            await worker.process_next(delay_ms=2000)
            is InboxScanOutcome.BUDGET_EXHAUSTED
        )

    assert not handled
    assert await processor.process_next() is MessageStatus.PROCESSED
    assert handled == [other.event_id]


async def test_conflict_does_not_restart_the_budget(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    worker = await prepare(queue_request, member_observed)
    processor = worker._processor
    session = await queue_request.get(AsyncSession)
    now = 0.0
    attempts = 0

    async def handle(item: BaseIntegrationEvent) -> None:
        nonlocal attempts, now
        attempts += 1
        if attempts == 1:
            now += 4
            await session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

    processor._handle = handle

    with patch(
        "src.infra.adapters.inbox_outbox.processors.inbox.monotonic", lambda: now
    ):
        assert (
            await worker.process_next(delay_ms=2000)
            is InboxScanOutcome.BUDGET_EXHAUSTED
        )
        assert attempts == 1
        assert await worker.process_next(delay_ms=2000) is MessageStatus.PROCESSED

    assert attempts == 2
    assert await processor.process_next() is None


async def test_evidence_cursor_survives_repeated_expiry_and_page_limit(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    first = replace(member_observed, joined_at=member_observed.observed_at)
    second = replace(member_update(first), guild_id="22", joined_at=first.joined_at)
    last = replace(member_update(second), guild_id="33", joined_at=first.joined_at)

    command = await prepare(queue_request, first, second, last)
    command_buffer = command._processor.selector.buffer
    started = command_buffer.clock()
    command_buffer.clock = lambda: started

    processor = await queue_request.get(EvidenceInboxProcessor)
    selector = processor.selector
    selector.buffer.settings = replace(
        selector.buffer.settings, max_candidate_batches=1, candidate_scan_budget_ms=3000
    )
    now = 0.0
    selector.buffer.clock = lambda: now

    selector.load(await selector.read(processor._reader, None))

    assert len(selector.buffer) == 3

    inbox = processor._inbox
    assert isinstance(inbox, SQLAlchemyInboxAdapter)
    original = inbox._claim_candidate
    attempts: list[str] = []
    handled: list[UUID] = []

    async def delayed(candidate: InboxCandidate) -> BaseIntegrationEvent | None:
        nonlocal now
        attempts.append(candidate.queue_key)
        if candidate.queue_key != last.guild_id:
            now += 2
            await inbox._session.execute(text("SELECT pg_sleep(1)"))

        return await original(candidate)

    async def record(item: BaseIntegrationEvent) -> None:
        handled.append(item.event_id)

    processor._handle = record

    with patch.object(inbox, "_claim_candidate", delayed):
        assert await processor.process_next() is InboxScanOutcome.BUDGET_EXHAUSTED
        assert attempts == ["11", "22"]
        assert not selector.buffer
        assert selector.cursor is not None
        assert await processor.process_next() is MessageStatus.PROCESSED

    assert attempts == ["11", "22", "33"]
    assert handled == [last.event_id]
    assert len(command_buffer) == 3
