import asyncio

import pytest
from dishka import AsyncContainer
from prometheus_client import CollectorRegistry
from sqlalchemy import delete, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.metrics.inbox import create_inbox_metrics
from src.infra.db.models.inbox import InboxDeliveryModel


@pytest.fixture
async def deferral(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> Inbox:
    inbox = await queue_request.get(Inbox)
    session = await queue_request.get(AsyncSession)
    subscription = InboxSubscription.COMMAND

    async with session.begin():
        await inbox.add(member_observed, subscription=subscription)

    async with session.begin() as attempt:
        assert (
            await inbox.get_next_pending(subscription=subscription) == member_observed
        )
        await attempt.rollback()

    return inbox


async def test_busy_delivery_is_skipped_until_rollback(
    deferral: Inbox,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
) -> None:
    session = await queue_request.get(AsyncSession)
    row = InboxDeliveryModel

    async with migration_engine.connect() as other:
        await other.execute(update(row).values(status=MessageStatus.PROCESSING))

        async with asyncio.timeout(2), session.begin():
            assert (
                await deferral.defer_selected(delay_ms=10000, error_code="busy")
                is DeferralOutcome.SKIPPED
            )

        await other.rollback()

    async with session.begin():
        assert (
            await deferral.defer_selected(
                delay_ms=10000, error_code="query_timeout", count_failure=False
            )
            is DeferralOutcome.SAVED
        )

    async with session.begin():
        delivery = (await session.scalars(select(row))).one()
        assert delivery.failure_count == 0
        assert delivery.last_error_code == "query_timeout"
        assert delivery.next_attempt_at is not None


async def test_stale_delivery_keeps_newer_deferral(
    deferral: Inbox,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    row = InboxDeliveryModel

    async with session.begin():
        await session.execute(
            update(row).values(failure_count=1, last_error_code="new")
        )

    async with session.begin():
        assert (
            await deferral.defer_selected(delay_ms=10000, error_code="old")
            is DeferralOutcome.STALE
        )
        assert await session.scalar(select(row.last_error_code)) == "new"


async def test_database_error_is_not_a_skip(
    deferral: Inbox,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)

    async with session.begin():
        await session.execute(text("SET TRANSACTION READ ONLY"))

        with pytest.raises(DBAPIError):
            await deferral.defer_selected(delay_ms=10000, error_code="restricted")

        await session.rollback()


async def test_missing_delivery_is_skipped_without_recreating_it(
    deferral: Inbox,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)

    async with session.begin():
        await session.execute(delete(InboxDeliveryModel))

    async with session.begin():
        assert (
            await deferral.defer_selected(
                delay_ms=10000, error_code="query_timeout", count_failure=False
            )
            is DeferralOutcome.SKIPPED
        )

    async with session.begin():
        assert (
            await inbox.get_next_pending(subscription=InboxSubscription.COMMAND) is None
        )
        assert await session.scalar(select(InboxDeliveryModel.id)) is None


async def test_reset_selection_is_stale(
    deferral: Inbox, queue_request: AsyncContainer
) -> None:
    session = await queue_request.get(AsyncSession)
    deferral.reset_selection()

    async with session.begin():
        outcome = await deferral.defer_selected(delay_ms=10000, error_code="old")

        assert outcome is DeferralOutcome.STALE
        assert await session.scalar(select(InboxDeliveryModel.next_attempt_at)) is None


@pytest.mark.parametrize("timeout", [True, False])
async def test_busy_delivery_counts_only_the_committed_skip(
    deferral: Inbox,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    timeout: bool,
) -> None:
    processor = await queue_request.get(InboxProcessor)
    assert processor._inbox is deferral
    registry = CollectorRegistry()
    processor.selector.buffer.metrics = create_inbox_metrics(registry)[
        processor.subscription
    ]
    code = "query_timeout" if timeout else "RuntimeError"

    async with migration_engine.connect() as other:
        await other.execute(
            update(InboxDeliveryModel).values(status=MessageStatus.PROCESSING)
        )

        async with asyncio.timeout(2):
            outcome = await processor._defer(delay_ms=10000, code=code, timeout=timeout)

        assert outcome is DeferralOutcome.SKIPPED
        await other.rollback()

    labels = {"subscription": processor.subscription.value}
    reason = "query_timeout" if timeout else "processing_error"

    for result in ("saved", "skipped", "stale", "error"):
        assert registry.get_sample_value(
            "discord_guild_inbox_deferrals_total",
            {**labels, "reason": reason, "outcome": result},
        ) == int(result == "skipped")

    assert registry.get_sample_value(
        "discord_guild_inbox_timeout_deferrals_unsaved_total", labels
    ) == int(timeout)
