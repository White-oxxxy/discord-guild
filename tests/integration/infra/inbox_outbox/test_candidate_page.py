import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from dishka import AsyncContainer
from prometheus_client import CollectorRegistry
from sqlalchemy import select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from sqlalchemy.pool import QueuePool

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.candidates.models import (
    InboxCandidate,
    InboxCandidateCursor,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.metrics.inbox import create_inbox_metrics
from src.infra.adapters.transactional_manager.retry import is_serialization_conflict
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.session import ReadSession
from tests.factories.observations import member_update

COMMAND = InboxSubscription.COMMAND


@pytest.mark.parametrize("failure", ["conflict", "exhausted", "timeout", "cancel"])
async def test_page_recovery(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    pool = migration_engine.pool
    assert isinstance(pool, QueuePool)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    listener = await queue_request.get(ResilientInboxProcessor[InboxProcessor])
    processor = listener._processor
    selector = processor.selector
    registry = CollectorRegistry()
    selector.buffer.metrics = create_inbox_metrics(registry)[COMMAND]
    handled: list[UUID] = []

    async def handle(event: BaseIntegrationEvent) -> None:
        assert (
            await (await session.connection()).get_isolation_level() == "SERIALIZABLE"
        )
        assert await session.scalar(text("SHOW transaction_read_only")) == "off"
        handled.append(event.event_id)

    processor._handle = handle
    blocked = replace(member_observed, stream_position=101)
    ready = replace(
        member_update(blocked), guild_id="99", user_id="88", stream_position=101
    )

    async with session.begin():
        for item in (blocked, ready):
            await inbox.add(item, subscription=COMMAND)

    page = await selector.read(processor._reader, None)

    assert len(page.heads) == 2
    now = 0.0
    selector.buffer.clock = lambda: now
    selector.load(page)
    position, key = page.heads[0]
    selector.finish(position, processed=False)
    selector.blocked = key
    now += selector.buffer.settings.candidate_ttl_ms / 1000 + 1
    assert selector.cursor is not None
    assert selector.cursor.after == position

    row = InboxDeliveryModel
    deferred = datetime.now(UTC) + timedelta(hours=1)
    async with session.begin():
        await session.execute(
            update(row)
            .where(row.event_id == blocked.event_id)
            .values(next_attempt_at=deferred)
        )

    read = SQLAlchemyInboxCandidateReader.read_page
    limit = processor._retry._settings.max_attempts
    conflicts = limit if failure == "exhausted" else int(failure == "conflict")
    reads: list[ReadSession] = []

    async def interrupt(
        adapter: SQLAlchemyInboxCandidateReader,
        *,
        subscription: InboxSubscription,
        blocked: InboxCandidate | None,
        cursor: InboxCandidateCursor | None,
        size: int,
    ) -> InboxCandidatePage:
        reader = adapter._session
        assert isinstance(reader, ReadSession)
        assert not session.in_transaction()
        assert pool.checkedout() == 0
        reads.append(reader)
        assert (
            await (await reader.connection()).get_isolation_level() == "READ COMMITTED"
        )
        assert await reader.scalar(text("SHOW transaction_read_only")) == "on"
        assert pool.checkedout() == 1

        if len(reads) <= conflicts:
            await reader.execute(
                text("SELECT crdb_internal.force_error('40001', 'page retry')")
            )
            pytest.fail("Expected SQLSTATE 40001")

        if len(reads) == 1:
            if failure == "cancel":
                task = asyncio.current_task()
                assert task is not None
                asyncio.get_running_loop().call_soon(task.cancel)

            async with asyncio.timeout(0.2 if failure == "timeout" else 5):
                await reader.execute(text("SELECT pg_sleep(3)"))
            pytest.fail("Expected an interrupted read")

        return await read(
            adapter,
            subscription=subscription,
            blocked=blocked,
            cursor=cursor,
            size=size,
        )

    def metric(name: str, **labels: str) -> float | None:
        return registry.get_sample_value(
            f"discord_guild_inbox_{name}", {"subscription": "command", **labels}
        )

    monkeypatch.setattr(SQLAlchemyInboxCandidateReader, "read_page", interrupt)
    async with asyncio.timeout(12):
        poll = asyncio.create_task(listener.process_next(delay_ms=2000))
        if failure == "conflict":
            assert await poll is MessageStatus.PROCESSED
        else:
            if failure == "cancel":
                with pytest.raises(asyncio.CancelledError):
                    await poll
            elif failure == "exhausted":
                with pytest.raises(DBAPIError) as raised:
                    await poll
                assert is_serialization_conflict(raised.value)
            else:
                with pytest.raises(TimeoutError):
                    await poll

            assert not handled
            assert not selector.gate.locked()
            assert selector.cursor is None
            assert selector.blocked is None
            assert selector.processed == 0
            assert not processor._inbox.has_selection
            assert metric("candidate_depth") == 0
            assert pool.checkedout() == 0
            assert await listener.process_next(delay_ms=2000) is MessageStatus.PROCESSED

    assert len(reads) == max(conflicts, 1) + 1
    assert len(set(reads)) == len(reads)
    assert all(not reader.in_transaction() for reader in reads)
    assert pool.checkedout() == 0
    assert handled == [ready.event_id]
    assert metric("serialization_conflicts_total") == conflicts
    assert metric("candidate_search_seconds_count") == len(reads) + 1
    assert metric("candidate_expired_total") == 1
    assert metric("polls_total", outcome="processed") == 1
    assert metric("polls_total", outcome="error") == int(
        failure in ("timeout", "exhausted")
    )
    assert metric("timeout_deferrals_saved_total") == 0
    assert metric("timeout_deferrals_unsaved_total") == 0

    async with session.begin():
        result = await session.execute(
            select(row.queue_key, row.status, row.failure_count, row.next_attempt_at)
            .where(row.subscription == COMMAND)
            .order_by(row.queue_key)
        )
        assert result.all() == [
            ("11", MessageStatus.PENDING, 0, deferred),
            ("99", MessageStatus.PROCESSED, 0, None),
        ]
