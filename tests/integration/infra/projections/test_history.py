import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.domain.event_store.base import MEMBER_HISTORY, EventStore
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey
from src.infra.adapters.event_store.exception import SequenceGapException
from src.infra.db.models.event_store import EventSequenceEntryModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.policies.stream import StreamKeyPolicy
from src.infra.projections.control.checkpoints import ProjectionCheckpoints
from src.infra.projections.control.types import MEMBER_HISTORY_GROUP
from tests.factories.member_history import make_confirmation, make_discovery


@pytest.mark.parametrize(("missing", "after"), [(1, 0), (2, 0), (3, 0), (3, 2)])
async def test_history_gap_stops_the_page_before_advancing_progress(
    projection_request: AsyncContainer,
    member_key: MemberKey,
    missing: int,
    after: int,
) -> None:
    session = await projection_request.get(AsyncSession)
    store = await projection_request.get(EventStore)
    reader = await projection_request.get(MemberHistoryReader)
    checkpoints = await projection_request.get(ProjectionCheckpoints)
    group = MEMBER_HISTORY_GROUP
    key = member_key.guild_id.value
    first = make_discovery(member_key)

    async with session.begin():
        first.aggregate_id = await store.get_or_create_stream(
            StreamKeyPolicy.for_event(first)
        )
        entries = await store.save(
            [first, make_confirmation(first), make_confirmation(first, 3)],
            expected_version=AggregateVersion.initial(),
        )

        if after:
            checkpoint = await checkpoints.acquire(group, key)
            assert checkpoint is not None
            await checkpoints.advance(checkpoint, through=after)

    async with session.begin():
        complete = await reader.read_page(key, after=0, through=8, limit=8)
        assert [item.event_id for item in complete] == [entry.id for entry in entries]
        assert await reader.read_page(key, after=3, through=8, limit=8) == []

        await session.execute(
            delete(EventSequenceEntryModel).where(
                EventSequenceEntryModel.id == entries[missing - 1].id
            )
        )

    with pytest.raises(SequenceGapException) as error:
        async with session.begin():
            checkpoint = await checkpoints.acquire(group, key)
            assert checkpoint is not None
            await reader.read_page(key, after=after, through=3, limit=3)
            await checkpoints.advance(checkpoint, through=3)

    assert error.value.sequence_name == MEMBER_HISTORY
    assert error.value.sequence_key == key
    assert error.value.position == missing

    async with session.begin():
        current = await checkpoints.acquire(group, key)
        assert current is not None
        assert current.applied_position == after
        assert current.target_position == 3
        assert await session.scalar(select(OutboxMessageModel)) is None
