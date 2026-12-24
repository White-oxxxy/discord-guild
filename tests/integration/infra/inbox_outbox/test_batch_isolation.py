from dataclasses import replace

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, QuarantineStatus
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from tests.factories.batch_isolation import IsolationProbe, Strategy, observations
from tests.factories.checkpoint import (
    CheckpointWriter,
    Position,
    StalePositionError,
    batch,
)
from tests.factories.inbox_batch import BatchConflict


@pytest.mark.parametrize("index", [0, 25, 49])
@pytest.mark.parametrize("strategy", list(Strategy))
async def test_conflict_stops_at_first_unaccepted_record(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    strategy: Strategy,
    index: int,
) -> None:
    writer = CheckpointWriter(app=checkpoint_app, fenced=True, bulk=True)
    start = await writer.store(await writer.acquire(), [member_observed])
    events = batch(member_observed, start.offset, 50)
    events[index] = replace(member_observed, user_id="99")
    items = observations(start.offset, events)
    probe = IsolationProbe(writer=writer)

    if strategy == Strategy.REPLAY:
        with pytest.raises(BatchConflict) as error:
            await probe.run(start, items, strategy)

        assert error.value.index == index
        assert probe.attempts == 2
        accepted = 0
    else:
        end = await probe.run(start, items, strategy)
        assert end.offset == items[index].record.offset
        accepted = index

        if strategy == Strategy.INDEX:
            assert probe.attempts == 2

        assert await probe.run(end, items[index:], strategy) == end

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await writer.read(session) == Position(
            offset=start.offset + accepted, epoch=start.epoch
        )

        for model in (InboxMessageModel, InboxDeliveryModel):
            ids = list(await session.scalars(select(model.event_id)))
            assert len(ids) == accepted + 1
            assert set(ids) == {
                member_observed.event_id,
                *(e.event_id for e in events[:accepted]),
            }

        original = await session.get(InboxMessageModel, member_observed.event_id)
        assert (
            original is not None
            and original.payload["user_id"] == member_observed.user_id
        )
        blocked = (await session.scalars(select(KafkaQuarantineModel))).one_or_none()
        barrier = (
            await session.scalars(select(InboxProcessingBarrierModel))
        ).one_or_none()

        if strategy == Strategy.REPLAY:
            assert blocked is None and barrier is None
            return

        assert blocked is not None and blocked.status == QuarantineStatus.MANUAL
        assert blocked.offset == start.offset + index
        assert blocked.payload == items[index].record.payload
        assert barrier is not None and barrier.quarantine_id == blocked.id
        assert barrier.scope == BarrierScope.PARTITION


@pytest.mark.parametrize("strategy", [Strategy.INDEX, Strategy.BISECT])
async def test_earlier_stored_conflict_precedes_later_local_conflict(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    strategy: Strategy,
) -> None:
    writer = CheckpointWriter(app=checkpoint_app, fenced=True, bulk=True)
    start = await writer.store(await writer.acquire(), [member_observed])
    events = batch(member_observed, start.offset, 10)
    events[2] = replace(member_observed, user_id="99")
    events[8] = replace(events[5], user_id="88")
    items = observations(start.offset, events)

    end = await IsolationProbe(writer=writer).run(start, items, strategy)
    assert end.offset == start.offset + 2

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert (
            await session.scalars(select(KafkaQuarantineModel.offset))
        ).one() == end.offset
        assert set(await session.scalars(select(InboxDeliveryModel.event_id))) == {
            member_observed.event_id,
            events[0].event_id,
            events[1].event_id,
        }


async def test_lost_ownership_rolls_back_prefix_and_quarantine(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    writer = CheckpointWriter(app=checkpoint_app, fenced=True, bulk=True)
    start = await writer.acquire()
    current = await writer.acquire()
    events = batch(member_observed, start.offset, 4)
    events[3] = replace(events[1], user_id="99")

    with pytest.raises(StalePositionError):
        await IsolationProbe(writer=writer).run(
            start, observations(start.offset, events), Strategy.INDEX
        )

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        assert await writer.read(session) == current
        for model in (
            InboxMessageModel,
            InboxDeliveryModel,
            KafkaQuarantineModel,
            InboxProcessingBarrierModel,
        ):
            assert await session.scalar(select(model).limit(1)) is None
