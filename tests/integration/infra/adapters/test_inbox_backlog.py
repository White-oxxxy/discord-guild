from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.metrics.inbox_backlog import InboxBacklogReader
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.backlog import seed_delayed_inbox
from tests.factories.observations import member_update


@pytest.mark.usefixtures("queue_request")
async def test_oldest_eligible_head_uses_enqueue_time(
    migration_engine: AsyncEngine,
) -> None:
    reader = InboxBacklogReader(_engine=migration_engine)
    row = InboxDeliveryModel
    await seed_delayed_inbox(migration_engine, 2)
    snapshot = await reader.read()
    assert snapshot.command is snapshot.evidence is None

    oldest = datetime(2025, 1, 1, tzinfo=UTC)
    newer = oldest + timedelta(hours=1)
    first = row.queue_key == "1000"
    second = row.queue_key == "1001"
    head = row.next_attempt_at.is_not(None)

    async with migration_engine.begin() as db:
        await db.execute(update(row).values(created_at=oldest.replace(tzinfo=None)))
        await db.execute(
            update(row).where(first, head).values(status=MessageStatus.PROCESSING)
        )
        await db.execute(
            update(row)
            .where(second, head)
            .values(
                created_at=newer.replace(tzinfo=None),
                next_attempt_at=func.now() - timedelta(seconds=1),
            )
        )

    snapshot = await reader.read()
    assert snapshot.command == newer
    assert snapshot.measured_at > newer

    async with migration_engine.begin() as db:
        await db.execute(
            update(row).where(first, head).values(status=MessageStatus.FAILED)
        )

    assert (await reader.read()).command == oldest

    async with migration_engine.begin() as db:
        await db.execute(update(row).values(status=MessageStatus.PROCESSED))

    assert (await reader.read()).command is None


async def test_inbox_age_is_independent_per_subscription(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    reader = InboxBacklogReader(_engine=migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    row = InboxDeliveryModel

    async with session.begin():
        await inbox.add(
            replace(
                member_update(member_observed), joined_at=member_observed.observed_at
            ),
            subscription=InboxSubscription.COMMAND,
        )
        await session.execute(
            update(row)
            .where(row.subscription == InboxSubscription.COMMAND)
            .values(next_attempt_at=func.now() + timedelta(days=1))
        )

    snapshot = await reader.read()
    assert snapshot.command is None
    assert snapshot.evidence is not None
    assert snapshot.measured_at >= snapshot.evidence


@pytest.mark.usefixtures("queue_request")
async def test_tied_event_times_use_delivery_id_before_checking_delay(
    migration_engine: AsyncEngine,
) -> None:
    await seed_delayed_inbox(migration_engine, 1)
    reader = InboxBacklogReader(_engine=migration_engine)
    row = InboxDeliveryModel

    async with migration_engine.begin() as db:
        first, second = (await db.scalars(select(row.id).order_by(row.id))).all()
        await db.execute(
            update(row).values(event_created_at=func.now(), next_attempt_at=None)
        )
        await db.execute(
            update(row)
            .where(row.id == first)
            .values(next_attempt_at=func.now() + timedelta(days=1))
        )

    assert (await reader.read()).command is None

    async with migration_engine.begin() as db:
        await db.execute(
            update(row).where(row.id == first).values(next_attempt_at=None)
        )
        await db.execute(
            update(row)
            .where(row.id == second)
            .values(next_attempt_at=func.now() + timedelta(days=1))
        )

    assert (await reader.read()).command is not None
