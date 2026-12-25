from dataclasses import replace

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import prepare_progress
from tests.factories.barrier_inbox import barrier_processor
from tests.factories.depth_search import PageQuery
from tests.factories.guarded_processor import register_barrier
from tests.factories.observations import member_update
from tests.factories.page_search import explain_page, page_search
from tests.ioc.database import engine_provider

pytestmark = pytest.mark.migrated_queue


@pytest.mark.parametrize("query", list(PageQuery))
async def test_barrier_registered_after_empty_preflight(
    query: PageQuery,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    reader = await queue_request.get(InboxCandidateReader)
    processors = (
        barrier_processor(await queue_request.get(InboxProcessor)),
        barrier_processor(await queue_request.get(EvidenceInboxProcessor)),
    )
    first = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    other = replace(
        member_update(first),
        action="add",
        roles=first.roles,
        guild_id="99",
        user_id="88",
        stream_position=1,
        joined_at=first.joined_at,
    )

    with page_search("preflight", query=query):
        async with session.begin():
            for item in (first, other):
                await inbox.add(item, subscription=InboxSubscription.COMMAND)

        async with session.begin():
            for processor in processors:
                page = await processor.selector.read(reader, None)
                assert [key.queue_key for _, key in page.heads] == ["11", "99"]
                processor.selector.buffer.clock = lambda: 0.0
                processor.selector.load(page)

        async with (
            create_container(engine_provider(migration_engine)) as app,
            app() as writer,
        ):
            await register_barrier(writer)

        async with session.begin():
            for processor in processors:
                page = await processor.selector.read(reader, None)
                assert [key.queue_key for _, key in page.heads] == ["99"]
                assert processor.selector.first() is not None

        async with session.begin():
            assert isinstance(reader, SQLAlchemyInboxCandidateReader)
            assert len(await explain_page(session, reader)) == 2

        for processor in processors:
            assert (
                await processor.process_with_recovery(delay_ms=60000)
                is MessageStatus.PROCESSED
            )
            assert await processor.process_with_recovery(delay_ms=60000) is None

    row = InboxDeliveryModel
    async with session.begin():
        state = await session.execute(
            select(
                row.queue_key, row.status, row.failure_count, row.next_attempt_at
            ).order_by(row.queue_key)
        )
        assert state.all() == [
            ("11", MessageStatus.PENDING, 0, None),
            ("11", MessageStatus.PENDING, 0, None),
            ("99", MessageStatus.PROCESSED, 0, None),
            ("99", MessageStatus.PROCESSED, 0, None),
        ]
