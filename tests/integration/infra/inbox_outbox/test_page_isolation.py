from dataclasses import replace
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, func, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.candidate import InboxCandidatePage
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from tests.factories import page_search
from tests.factories.barrier_guard import prepare_progress
from tests.factories.barrier_inbox import barrier_processor
from tests.factories.barrier_queue import add_barriers
from tests.factories.concurrent_search import compare_workers
from tests.factories.depth_search import PageQuery
from tests.factories.observations import member_update
from tests.factories.page_isolation import PageMode, PageProcessor, page_sessions
from tests.factories.runner_probe import RunnerProbe

pytestmark = pytest.mark.migrated_queue


@pytest.mark.parametrize(
    "mode,candidate_key",
    [(mode, False) for mode in PageMode] + [(PageMode.COMMITTED, True)],
)
@pytest.mark.parametrize("change", ["register", "release", "defer"])
async def test_page_change(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    mode: PageMode,
    candidate_key: bool,
    change: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    base = barrier_processor(
        await queue_request.get(InboxProcessor), candidate_key=candidate_key
    )
    processor = PageProcessor.from_processor(
        base, await page_sessions(queue_request, mode)
    )
    first = replace(member_observed, stream_position=101)
    second = replace(
        member_update(first), guild_id="99", user_id="88", stream_position=101
    )
    handled: list[UUID] = []

    async def handle(event: BaseIntegrationEvent) -> None:
        assert await session.scalar(text("SHOW transaction_read_only")) == "off"
        connection = await session.connection()
        assert await connection.get_isolation_level() == "SERIALIZABLE"
        handled.append(event.event_id)

    processor._handle = handle
    async with session.begin():
        for item in (first, second):
            await inbox.add(item, subscription=InboxSubscription.COMMAND)

    async def release() -> None:
        async with migration_engine.begin() as writer:
            await writer.execute(delete(InboxProcessingBarrierModel))

    if change == "release":
        await add_barriers(migration_engine, 11, 11)

    check = page_search.check_barriers

    async def change_after_exists(reader: AsyncSession) -> bool:
        found = await check(reader)
        readonly = mode is not PageMode.SHARED
        assert session.in_transaction() is not readonly
        assert await reader.scalar(text("SHOW transaction_read_only")) == (
            "on" if readonly else "off"
        )
        connection = await reader.connection()
        assert await connection.get_isolation_level() == (
            "READ COMMITTED" if mode is PageMode.COMMITTED else "SERIALIZABLE"
        )
        if change == "register":
            await add_barriers(migration_engine, 11, 11)
        elif change == "release":
            await release()

        return found

    selector = processor.selector
    selector.buffer.clock = lambda: 0.0
    selector.processed = selector.buffer.settings.max_consecutive_claims
    row = InboxDeliveryModel

    with page_search.page_search("preflight", query=PageQuery.SEMI):
        with monkeypatch.context() as patch:
            patch.setattr(page_search, "check_barriers", change_after_exists)
            page = await processor._search()

        assert isinstance(page, InboxCandidatePage)
        assert not session.in_transaction()
        expected = ["11", "99"]
        if change == "release" and mode is not PageMode.COMMITTED:
            expected = ["99"]
        assert [key.queue_key for _, key in page.heads] == expected
        selector.load(page)

        if change == "defer":
            async with migration_engine.begin() as writer:
                await writer.execute(
                    update(row)
                    .where(row.queue_key == "11")
                    .values(next_attempt_at=func.now() + text("INTERVAL '1 hour'"))
                )

        assert await processor.process_next() is MessageStatus.PROCESSED
        if change == "release" and mode is PageMode.COMMITTED:
            assert handled == [first.event_id]
        else:
            assert handled == [second.event_id]

        if change == "register":
            await release()
        elif change == "defer":
            async with migration_engine.begin() as writer:
                await writer.execute(
                    update(row)
                    .where(row.queue_key == "11")
                    .values(next_attempt_at=None)
                )

        assert await processor.process_next() is MessageStatus.PROCESSED
        assert await processor.process_next() is None

    assert len(handled) == 2
    assert set(handled) == {first.event_id, second.event_id}


@pytest.mark.parametrize("mode", list(PageMode))
async def test_page_runner(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    mode: PageMode,
) -> None:
    probe = RunnerProbe(mode=mode)
    await compare_workers(
        queue_request,
        migration_engine,
        member_observed,
        PageQuery.IDS,
        groups=20,
        depth=4,
        blocked=16,
        count=16,
        probe=probe,
        accessible=True,
    )
    assert probe.diagnostics.attempts["after_first"] > 0
