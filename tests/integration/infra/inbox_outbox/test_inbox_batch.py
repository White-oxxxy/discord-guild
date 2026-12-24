from dataclasses import replace

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageConflictException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from tests.factories.checkpoint import (
    CheckpointWriter,
    Position,
    StalePositionError,
    batch,
)


@pytest.mark.parametrize("bulk", [False, True])
async def test_mixed_subscriptions(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    bulk: bool,
) -> None:
    writer = CheckpointWriter(app=checkpoint_app, fenced=True, bulk=bulk)
    start = await writer.acquire()
    first, second = batch(member_observed, start.offset, 2)
    first = replace(first, joined_at=member_observed.observed_at)

    end = await writer.store(start, [first, second])

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        rows = await session.execute(
            select(
                InboxDeliveryModel.event_id,
                InboxDeliveryModel.subscription,
                InboxDeliveryModel.queue_key,
                InboxDeliveryModel.status,
            )
        )
        assert set(rows) == {
            (first.event_id, InboxSubscription.COMMAND, "11", MessageStatus.PENDING),
            (first.event_id, InboxSubscription.EVIDENCE, "11", MessageStatus.PENDING),
            (second.event_id, InboxSubscription.COMMAND, "11", MessageStatus.PENDING),
        }
        assert await writer.read(session) == end == Position(offset=102, epoch=1)


async def test_duplicate_and_missing_subscription(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    writer = CheckpointWriter(app=checkpoint_app, fenced=True, bulk=True)
    start = await writer.acquire()
    first = replace(member_observed, joined_at=member_observed.observed_at)
    second = batch(member_observed, 103, 1)[0]
    position = await writer.store(start, [first, first])
    row = InboxDeliveryModel

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)

        async with session.begin():
            await session.execute(
                delete(row).where(row.subscription == InboxSubscription.EVIDENCE)
            )
            original = (
                await session.execute(
                    update(row)
                    .values(
                        status=MessageStatus.PROCESSED, processed_at=first.observed_at
                    )
                    .returning(row.id)
                )
            ).scalar_one()

    end = await writer.store(position, [first, second, first])
    end = await writer.store(end, [first, second])

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await writer.read(session) == end == Position(offset=107, epoch=1)
        assert set(await session.scalars(select(InboxMessageModel.event_id))) == {
            first.event_id,
            second.event_id,
        }

        rows = (
            await session.execute(select(row.event_id, row.subscription, row.status))
        ).all()
        assert len(rows) == 3
        assert set(rows) == {
            (first.event_id, InboxSubscription.COMMAND, MessageStatus.PROCESSED),
            (first.event_id, InboxSubscription.EVIDENCE, MessageStatus.PENDING),
            (second.event_id, InboxSubscription.COMMAND, MessageStatus.PENDING),
        }
        assert (
            await session.scalar(select(row.processed_at).where(row.id == original))
            == first.observed_at
        )


@pytest.mark.parametrize("stored", [False, True])
async def test_batch_conflict_rolls_back(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    stored: bool,
) -> None:
    writer = CheckpointWriter(app=checkpoint_app, fenced=True, bulk=True)
    position = await writer.acquire()
    first, second = batch(member_observed, position.offset, 2)
    changed = replace(first, user_id="99")

    if stored:
        position = await writer.store(position, [first])

    with pytest.raises(InboxMessageConflictException) as error:
        await writer.store(
            position, [second, changed] if stored else [first, second, changed]
        )

    assert error.value.event_id == first.event_id

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await writer.read(session) == position

        for model in (InboxMessageModel, InboxDeliveryModel):
            ids = list(await session.scalars(select(model.event_id)))
            assert ids == ([first.event_id] if stored else [])


async def test_batch_retry_after_handover(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    writer = CheckpointWriter(app=checkpoint_app, fenced=True, bulk=True)
    start = await writer.acquire()
    events = batch(member_observed, start.offset, 10)

    async def transfer() -> None:
        assert await writer.acquire() == Position(offset=100, epoch=2)

    with pytest.raises(StalePositionError):
        await writer.store(start, events, after_read=transfer)

    assert writer.retries == 1

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await writer.read(session) == Position(offset=100, epoch=2)
        assert await session.scalar(select(InboxMessageModel.event_id)) is None
        assert await session.scalar(select(InboxDeliveryModel.id)) is None


@pytest.mark.parametrize("size", [1, 10, 50])
async def test_batch_matches_row_writes(
    size: int,
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    events = batch(member_observed, 100, size)
    calls = 0

    def count(*args: object) -> None:
        nonlocal calls
        calls += 1

    async def write(
        writer: CheckpointWriter, start: Position, expected: int
    ) -> Position:
        nonlocal calls
        calls = 0
        event.listen(migration_engine.sync_engine, "before_cursor_execute", count)
        try:
            end = await writer.store(start, events)
        finally:
            event.remove(migration_engine.sync_engine, "before_cursor_execute", count)

        assert calls == expected
        return end

    async def snapshot(
        session: AsyncSession,
    ) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
        messages = await session.execute(
            select(*InboxMessageModel.__table__.columns).order_by(
                InboxMessageModel.event_id
            )
        )
        deliveries = await session.execute(
            select(
                *(
                    column
                    for column in InboxDeliveryModel.__table__.columns
                    if column.name not in {"id", "created_at", "updated_at"}
                )
            ).order_by(InboxDeliveryModel.event_id)
        )
        return [dict(row) for row in messages.mappings()], [
            dict(row) for row in deliveries.mappings()
        ]

    writer = CheckpointWriter(app=checkpoint_app, fenced=True)
    start = await writer.acquire()
    end = await write(writer, start, 2 * size + 1)

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        async with session.begin():
            reference = await snapshot(session)
            await session.execute(delete(InboxDeliveryModel))
            await session.execute(delete(InboxMessageModel))
            await session.execute(
                text(
                    "UPDATE checkpoint_probe SET next_offset = 100 WHERE partition_id = 0"
                )
            )

    writer.bulk = True
    assert await write(writer, start, 3) == end

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await snapshot(session) == reference

    repeated = await write(writer, end, 4)
    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await snapshot(session) == reference
        assert (
            await writer.read(session)
            == repeated
            == Position(offset=100 + 2 * size, epoch=start.epoch)
        )
