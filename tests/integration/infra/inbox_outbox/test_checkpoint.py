import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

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


@pytest.mark.parametrize("fenced", [False, True])
@pytest.mark.parametrize("new_first", [False, True])
async def test_checkpoint_handover(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    fenced: bool,
    new_first: bool,
) -> None:
    old = CheckpointWriter(app=checkpoint_app, fenced=fenced)
    new = CheckpointWriter(app=checkpoint_app, fenced=fenced)
    previous = await old.acquire()
    current = await new.acquire()
    events = batch(member_observed, previous.offset, 10)

    if new_first:
        await new.store(current, events[:5])

    if fenced or new_first:
        with pytest.raises(StalePositionError):
            await old.store(previous, batch(member_observed, previous.offset, 10))

        if not new_first:
            await new.store(current, events[:5])
    else:
        await old.store(previous, events)

    accepted = 5 if fenced or new_first else 10
    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await new.read(session) == Position(
            offset=100 + accepted, epoch=current.epoch
        )

        for model in (InboxMessageModel, InboxDeliveryModel):
            ids = list(await session.scalars(select(model.event_id)))
            assert len(ids) == accepted
            assert set(ids) == {item.event_id for item in events[:accepted]}


async def test_serialization_retry_keeps_old_epoch(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    old = CheckpointWriter(app=checkpoint_app, fenced=True)
    new = CheckpointWriter(app=checkpoint_app, fenced=True)
    previous = await old.acquire()
    events = batch(member_observed, previous.offset, 5)

    async def transfer() -> None:
        assert await new.acquire() == Position(offset=100, epoch=2)

    with pytest.raises(StalePositionError):
        await old.store(previous, events, after_read=transfer)

    assert old.retries == 1

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await new.read(session) == Position(offset=100, epoch=2)
        assert await session.scalar(select(InboxMessageModel.event_id)) is None
        assert await session.scalar(select(InboxDeliveryModel.id)) is None


@pytest.mark.parametrize("fenced", [False, True])
async def test_concurrent_position_update(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    fenced: bool,
) -> None:
    first = CheckpointWriter(app=checkpoint_app, fenced=fenced)
    second = CheckpointWriter(app=checkpoint_app, fenced=fenced)
    position = await first.acquire()
    accepted = batch(member_observed, position.offset, 5)
    delayed = batch(member_observed, position.offset, 10)

    async def advance() -> None:
        await second.store(position, accepted)

    with pytest.raises(StalePositionError):
        await first.store(position, delayed, after_read=advance)

    assert first.retries == 1

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await first.read(session) == Position(offset=105, epoch=position.epoch)

        for model in (InboxMessageModel, InboxDeliveryModel):
            ids = list(await session.scalars(select(model.event_id)))
            assert len(ids) == len(accepted)
            assert set(ids) == {item.event_id for item in accepted}
