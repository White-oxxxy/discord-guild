from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import event, func, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.candidates.models import (
    InboxCandidate,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.candidates.selector import InboxCandidateSelector
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxPageReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.inbox_search import SplitSearchProcessor
from tests.factories.observations import member_update
from tests.ioc.database import engine_provider

COMMAND = InboxSubscription.COMMAND


@pytest.mark.parametrize(("split", "expected"), [(False, 1), (True, 2)])
async def test_experimental_search_preserves_transaction_boundaries(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    split: bool,
    expected: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    base = await queue_request.get(InboxProcessor)
    other = replace(member_update(member_observed), guild_id="99")

    async with session.begin():
        await base._inbox.add(member_observed, subscription=COMMAND)
        await base._inbox.add(other, subscription=COMMAND)
        await session.execute(
            update(InboxDeliveryModel)
            .where(InboxDeliveryModel.event_id == member_observed.event_id)
            .values(next_attempt_at=func.now() + timedelta(hours=1))
        )

    processor = SplitSearchProcessor(
        base._inbox,
        base._transactional_manager,
        base._handle,
        base._reader,
        selector=base.selector,
        subscription=COMMAND,
        split=split,
    )
    transactions = 0

    def began(*_args: object) -> None:
        nonlocal transactions
        transactions += 1

    event.listen(session.sync_session, "after_begin", began)
    try:
        page = await processor._search()
    finally:
        event.remove(session.sync_session, "after_begin", began)

    assert isinstance(page, InboxCandidatePage)
    assert [key.queue_key for _, key in page.heads] == [other.guild_id]
    assert transactions == expected
    assert not session.in_transaction()


@pytest.mark.parametrize("after_page", [False, True])
async def test_split_search_rechecks_head_after_late_insert(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    after_page: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    base = await queue_request.get(InboxProcessor)
    blocked = member_observed
    earlier = replace(member_update(blocked), guild_id="99")
    later = member_update(earlier)
    row = InboxDeliveryModel

    async with session.begin():
        for item in (blocked, later):
            await inbox.add(item, subscription=COMMAND)

        await session.execute(
            update(row)
            .where(row.event_id == blocked.event_id)
            .values(next_attempt_at=func.now() + timedelta(hours=1))
        )

    observed: list[BaseIntegrationEvent] = []

    async def handle(event: BaseIntegrationEvent) -> None:
        observed.append(event)

    processor = replace(base, _handle=handle)
    read = InboxCandidateSelector.read
    pages = 0

    async def insert() -> None:
        assert not session.in_transaction()
        async with (
            create_container(engine_provider(migration_engine)) as app,
            app() as request,
        ):
            writer = await request.get(Inbox)
            db = await request.get(AsyncSession)

            async with db.begin():
                await writer.add(earlier, subscription=COMMAND)

    async def interleave(
        selector: InboxCandidateSelector,
        reader: InboxPageReader,
        skipped: InboxCandidate | None,
    ) -> InboxCandidatePage:
        nonlocal pages
        pages += 1
        assert skipped is not None
        assert skipped.queue_key == blocked.guild_id

        if not after_page:
            await insert()

        page = await read(selector, reader, skipped)

        if after_page:
            await insert()

        return page

    with patch.object(InboxCandidateSelector, "read", interleave):
        assert await processor.process_next() == MessageStatus.PROCESSED

    assert pages == 1
    assert observed == [earlier]
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert await processor.process_next() is None
    assert observed == [earlier, later]

    async with session.begin():
        await session.execute(
            update(row)
            .where(row.event_id == blocked.event_id)
            .values(next_attempt_at=None)
        )

    processor.selector.reset()

    with patch.object(InboxCandidateSelector, "read", interleave):
        assert await processor.process_next() == MessageStatus.PROCESSED

    assert pages == 1
    assert observed == [earlier, later, blocked]


async def test_claim_respects_deferral_committed_after_page_read(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    base = await queue_request.get(InboxProcessor)
    first = member_observed
    second = member_update(first)
    ready = replace(member_update(second), guild_id="99")
    row = InboxDeliveryModel

    async with session.begin():
        for item in (first, second, ready):
            await inbox.add(item, subscription=COMMAND)

    observed: list[BaseIntegrationEvent] = []

    async def handle(event: BaseIntegrationEvent) -> None:
        observed.append(event)

    processor = replace(base, _handle=handle)
    selector = processor.selector
    page = await selector.read(processor._reader, None)

    assert [key.queue_key for _, key in page.heads] == [first.guild_id, ready.guild_id]
    selector.load(page)

    async with session.begin():
        await session.execute(
            update(row)
            .where(row.event_id == first.event_id)
            .values(next_attempt_at=func.now() + timedelta(hours=1))
        )

    assert await processor.process_next() == MessageStatus.PROCESSED
    assert await processor.process_next() is None
    assert observed == [ready]

    async with session.begin():
        await session.execute(
            update(row)
            .where(row.event_id == first.event_id)
            .values(next_attempt_at=None)
        )

    assert await processor.process_next() == MessageStatus.PROCESSED
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert observed == [ready, first, second]
