from dataclasses import replace
from typing import Literal

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, tuple_

from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.db.models.inbox import InboxDeliveryModel

type Mode = Literal["two", "one", "batch"]


async def filter_active(processor: InboxProcessor) -> None:
    selector = processor.selector
    buffer = selector.buffer
    size = len(buffer)

    if size < 2 or selector.processed != size:
        return

    inbox = processor._inbox
    assert isinstance(inbox, SQLAlchemyInboxAdapter)
    keys = [(k.source_context, k.aggregate_type, k.queue_key) for _, k in buffer._heads]
    row = InboxDeliveryModel
    key = (row.source_context, row.aggregate_type, row.queue_key)
    query = (
        select(*key)
        .distinct()
        .where(
            row.subscription == selector.subscription,
            row.status.in_((MessageStatus.PENDING, MessageStatus.PROCESSING)),
            tuple_(*key).in_(keys),
        )
    )

    async with processor._transaction():
        active = {tuple(row) for row in await inbox._session.execute(query)}

    for candidate in keys:
        if not buffer:
            break

        if candidate in active:
            buffer.rotate()
        else:
            buffer.discard()

    selector.processed = len(buffer)


async def select_mode(
    app: AsyncContainer, mode: Mode, patch: pytest.MonkeyPatch
) -> None:
    selectors = await app.get(InboxSelectors)
    for selector in (selectors.command, selectors.evidence):
        selector.reset()
        settings = selector.buffer.settings
        selector.buffer.settings = replace(
            settings, max_candidate_rounds=1 if mode == "one" else 2
        )

    if mode == "batch":
        original = InboxProcessor._process_next

        async def process(processor: InboxProcessor) -> MessageStatus | None:
            await filter_active(processor)
            return await original(processor)

        patch.setattr(InboxProcessor, "_process_next", process)
