from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.candidate import CandidatePosition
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
from tests.factories.observations import member_update
from tests.ioc.database import engine_provider

COMMAND = InboxSubscription.COMMAND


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
    transaction = processor._transaction
    steps: list[str] = []

    @asynccontextmanager
    async def interleave(
        *, position: CandidatePosition | None = None, direct: bool = False
    ) -> AsyncIterator[None]:
        async with transaction(position=position, direct=direct):
            isolation = await session.scalar(text("SHOW transaction_isolation"))
            assert str(isolation).lower() == "serializable"
            yield

        assert not session.in_transaction()
        steps.append("first" if direct else "page" if position is None else "claim")

        if not observed and len(steps) == (2 if after_page else 1):
            async with (
                create_container(engine_provider(migration_engine)) as app,
                app() as request,
            ):
                writer = await request.get(Inbox)
                db = await request.get(AsyncSession)

                async with db.begin():
                    await writer.add(earlier, subscription=COMMAND)

    with patch.object(processor, "_transaction", interleave):
        assert await processor.process_next() == MessageStatus.PROCESSED

    assert steps == ["first", "page", "claim"]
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
    steps.clear()

    with patch.object(processor, "_transaction", interleave):
        assert await processor.process_next() == MessageStatus.PROCESSED

    assert steps == ["first"]
    assert observed == [earlier, later, blocked]

    steps.clear()
    with patch.object(processor, "_transaction", interleave):
        assert await processor.process_next() is None

    assert steps == ["first"]
