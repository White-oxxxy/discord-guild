from pathlib import Path
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel


@pytest.fixture(autouse=True)
def fixed_scan_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "src.infra.adapters.inbox_outbox.processors.inbox.monotonic",
        lambda: 0.0,
    )


async def test_serialization_failure_replays_inbox_and_rolls_back_writes(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    journal = await queue_request.get(MemberHistoryReader)
    handler = await queue_request.get(DirectoryObservationHandler)
    handle = handler.handle
    attempts: list[int] = []

    async with session.begin():
        await inbox.add(member_observed, subscription=InboxSubscription.COMMAND)

    async def observe(
        self: DirectoryObservationHandler, event: BaseIntegrationEvent
    ) -> None:
        assert event.event_id == member_observed.event_id
        assert await session.scalar(select(OutboxMessageModel.id)) is None

        await handle(event)
        attempts.append(await journal.latest_position(member_observed.guild_id))

        if len(attempts) == 1:
            await session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

    monkeypatch.setattr(DirectoryObservationHandler, "handle", observe)
    processor = await queue_request.get(InboxProcessor)
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert attempts == [3, 3]
    assert await processor.process_next() is None

    async with session.begin():
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PROCESSED
        )
        ids = set(await session.scalars(select(OutboxMessageModel.event_id)))
        assert len(ids) == 5
        revisions = await journal.read_page(
            member_observed.guild_id, after=0, through=3, limit=3
        )
        assert [row.stream_position for row in revisions] == [1, 2, 3]
        assert {row.event_id for row in revisions} <= ids


@pytest.mark.parametrize("recovery", [False, True])
async def test_exhausted_retries_leave_message_pending(
    recovery: bool,
    queue_request: AsyncContainer,
    config_path: Path,
    member_observed: GuildMemberObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with config_path.open("a") as config:
        config.write("\n[cockroach.retry]\nmax_attempts = 2\n")

    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    mark = inbox.mark_as_processed
    attempts = 0

    async with session.begin():
        await inbox.add(member_observed, subscription=InboxSubscription.COMMAND)

    async def conflict(event_id: UUID, *, subscription: InboxSubscription) -> None:
        nonlocal attempts
        await mark(event_id, subscription=subscription)
        attempts += 1
        await session.execute(text("SELECT crdb_internal.force_retry('1h'::INTERVAL)"))

    with monkeypatch.context() as patch:
        patch.setattr(inbox, "mark_as_processed", conflict)

        with pytest.raises(DBAPIError) as raised:
            if recovery:
                await processor.process_with_recovery(delay_ms=2000)
            else:
                await processor.process_next()

    assert getattr(raised.value.orig, "sqlstate", None) == "40001"
    assert attempts == 2

    async with session.begin():
        delivery = await session.scalar(
            select(InboxDeliveryModel).where(
                InboxDeliveryModel.subscription == InboxSubscription.COMMAND
            )
        )
        assert delivery is not None
        assert delivery.status == MessageStatus.PENDING
        assert delivery.failure_count == 0
        assert delivery.next_attempt_at is None
        assert delivery.last_error_code is None
        assert await session.scalar(select(OutboxMessageModel.id)) is None
        journal = await queue_request.get(MemberHistoryReader)
        assert await journal.latest_position(member_observed.guild_id) == 0

    assert await processor.process_next() == MessageStatus.PROCESSED
