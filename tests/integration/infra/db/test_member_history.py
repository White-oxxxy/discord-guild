import asyncio
from dataclasses import replace
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from alembic.util import CommandError
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.domain.event.member import EmptyRolesDiscoveredDomainEvent
from src.domain.event_store.base import MEMBER_HISTORY, EventStore, StreamAppend
from src.domain.event_store.exception import (
    OptimisticLockException,
    StreamNotFoundException,
)
from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.member.base import MemberKey
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.event_store.exception import InvalidSequencePageLimitException
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.models.event_store import (
    EventSequenceEntryModel,
    EventSequenceModel,
)
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.policies.stream import StreamKeyPolicy
from tests.factories.history import observation
from tests.factories.legacy_history import HistoryPositionModel, MemberHistoryModel
from tests.factories.member_history import (
    make_confirmation,
    make_discovery,
    make_history_row,
)


async def test_sequence_replay_across_pages(
    queue_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    convertor = await queue_request.get(DirectoryEventConvertor)
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(MemberHistoryReader)
    first = make_discovery(member_key)

    async with session.begin():
        assert await reader.latest_position("11") == 0
        first.aggregate_id = await store.get_or_create_stream(
            StreamKeyPolicy.for_event(first)
        )
        second = make_confirmation(first)
        third = make_confirmation(first, 3)
        events = [first, second, third]
        entries = await store.save(events, expected_version=AggregateVersion.initial())

    expected = [MemberHistoryFactoryV1.from_entry(entry, events) for entry in entries]
    assert all(entry.id.version == 7 for entry in entries)

    async with session.begin():
        assert await reader.latest_position("11") == 3
        assert await reader.latest_position("22") == 0
        assert await reader.read_page("22", after=0, through=3, limit=1) == []
        assert await reader.read_page("11", after=0, through=2, limit=1) == expected[:1]
        assert (
            await reader.read_page("11", after=1, through=2, limit=2) == expected[1:2]
        )
        replay = await reader.read_page("11", after=0, through=3, limit=5)
        assert replay == expected
        assert [convertor.to_outbox_event(r) for r in replay] == [
            convertor.to_outbox_event(r) for r in expected
        ]
        assert await session.scalar(select(OutboxMessageModel)) is None

        for limit in (0, -1, True):
            with pytest.raises(InvalidSequencePageLimitException):
                await reader.read_page("11", after=0, through=3, limit=limit)


async def test_batch_and_rollback(
    queue_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(MemberHistoryReader)
    streams = []

    for user in ("22", "23"):
        key = replace(member_key, user_id=UserDiscordIdValue(user))
        first = make_discovery(key)
        first.aggregate_id = await store.get_or_create_stream(
            StreamKeyPolicy.for_event(first)
        )
        empty = EmptyRolesDiscoveredDomainEvent(
            aggregate_id=first.aggregate_id,
            aggregate_version=AggregateVersion(2),
            membership_id=first.id,
            observation=observation(key, 2),
        )
        streams.append(
            StreamAppend(
                events=[first, empty], expected_version=AggregateVersion.initial()
            )
        )

    await session.commit()
    entries = await store.save_batch(streams)
    assert [entry.position for entry in entries] == [1, 2]
    await session.rollback()

    assert await reader.latest_position("11") == 0
    assert await session.scalar(select(EventSequenceEntryModel)) is None
    assert await store.load(entries[0].event.aggregate_id) == []
    assert [e.position for e in await store.save_batch(streams)] == [1, 2]


async def test_sequence_constraints(
    queue_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    first = make_discovery(member_key)

    async with session.begin():
        first.aggregate_id = await store.get_or_create_stream(
            StreamKeyPolicy.for_event(first)
        )
        entries = await store.save(
            [first, make_confirmation(first)],
            expected_version=AggregateVersion.initial(),
        )

    def row(name: str, position: int, index: int) -> EventSequenceEntryModel:
        return EventSequenceEntryModel(
            id=uuid7_native(),
            domain_event_id=entries[index].event.id,
            sequence_name=name,
            sequence_key="11",
            position=Decimal(position),
            recorded_at=entries[index].recorded_at,
        )

    async with session.begin():
        session.add(
            EventSequenceModel(
                sequence_name="other", sequence_key="11", last_position=Decimal(1)
            )
        )
        await session.flush()
        session.add(row("other", 1, 0))

    missing = row(MEMBER_HISTORY, 3, 0)
    missing.domain_event_id = uuid4()

    for invalid in (row(MEMBER_HISTORY, 3, 0), row(MEMBER_HISTORY, 1, 1), missing):
        with pytest.raises(IntegrityError):
            async with session.begin():
                session.add(invalid)


async def test_migration_preserves_publications_and_assigns_missing_positions(
    migration_engine: AsyncEngine,
    event_models: DomainEventModelMapper,
    member_key: MemberKey,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0007")
    first = make_discovery(member_key)
    confirmation = make_confirmation(first)
    stream = AggregateStreamModelConvertor.from_event(first)
    stream.current_version = 2
    public_id = uuid7_native()

    async with AsyncSession(migration_engine) as session, session.begin():
        session.add(stream)
        await session.flush()
        session.add_all([event_models.to_orm(first), event_models.to_orm(confirmation)])
        session.add(HistoryPositionModel(guild_id="11", last_position=Decimal(1)))
        session.add(
            MemberHistoryModel(
                **(
                    make_history_row()
                    | {
                        "event_id": public_id,
                        "aggregate_id": first.aggregate_id.value,
                        "membership_id": first.id,
                        "fact_id": first.id,
                        "action": "discovered",
                        "observation_id": first.observation.observation_id,
                        "observed_at": first.observation.observed_at,
                        "recorded_at": first.created_at,
                    }
                )
            )
        )

    await asyncio.to_thread(command.upgrade, config, "head")

    async with AsyncSession(migration_engine) as session:
        query = select(EventSequenceEntryModel).order_by(
            EventSequenceEntryModel.position
        )
        original, revised = (await session.scalars(query)).all()
        assert original.id == public_id
        assert original.domain_event_id == first.id
        assert original.recorded_at == first.created_at
        assert revised.domain_event_id == confirmation.id
        assert revised.id.version == 7
        assert revised.position == 2
        assert await session.scalar(select(EventSequenceModel.last_position)) == 2
        assert await session.scalar(select(OutboxMessageModel)) is None

    await asyncio.to_thread(command.downgrade, config, "0007")
    await asyncio.to_thread(command.upgrade, config, "head")

    async with AsyncSession(migration_engine) as session:
        assert (
            await session.scalars(
                select(EventSequenceEntryModel.id).order_by(
                    EventSequenceEntryModel.position
                )
            )
        ).all() == [public_id, revised.id]


async def test_migration_refuses_orphaned_history(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0007")

    async with AsyncSession(migration_engine) as session, session.begin():
        session.add(HistoryPositionModel(guild_id="11", last_position=Decimal(1)))
        session.add(MemberHistoryModel(**make_history_row()))

    with pytest.raises(CommandError, match="Unmatched"):
        await asyncio.to_thread(command.upgrade, config, "head")

    async with AsyncSession(migration_engine) as session:
        assert await session.scalar(select(MemberHistoryModel)) is not None


async def test_migration_preserves_fact_across_batches(
    migration_engine: AsyncEngine,
    event_models: DomainEventModelMapper,
    member_key: MemberKey,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0007")
    streams = []
    events = []

    for number in range(1, 501):
        key = replace(member_key, user_id=UserDiscordIdValue(str(number)))
        discovery = make_discovery(key)
        discovery.aggregate_id = EntityIdValue(UUID(int=number))
        streams.append(AggregateStreamModelConvertor.from_event(discovery))
        events.append(discovery)

    streams[-1].current_version = 2
    confirmation = make_confirmation(events[-1])

    async with AsyncSession(migration_engine) as session, session.begin():
        session.add_all(streams)
        await session.flush()
        session.add_all(event_models.to_orm(event) for event in events)
        session.add(event_models.to_orm(confirmation))

    await asyncio.to_thread(command.upgrade, config, "head")

    async with AsyncSession(migration_engine) as session:
        statement = select(EventSequenceEntryModel.domain_event_id).order_by(
            EventSequenceEntryModel.position
        )
        assert list(await session.scalars(statement)) == [
            *(event.id for event in events),
            confirmation.id,
        ]
        assert await session.scalar(select(EventSequenceModel.last_position)) == 501


async def test_batch_conflict_rolls_back_other_streams(
    queue_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(MemberHistoryReader)
    first = make_discovery(member_key)
    second = make_discovery(replace(member_key, user_id=UserDiscordIdValue("23")))
    initial = AggregateVersion.initial()

    async with session.begin():
        for event in (first, second):
            event.aggregate_id = await store.get_or_create_stream(
                StreamKeyPolicy.for_event(event)
            )

        await store.save([second], expected_version=initial)

    with pytest.raises(OptimisticLockException):
        async with session.begin():
            await store.save_batch(
                [
                    StreamAppend(events=[first], expected_version=initial),
                    StreamAppend(events=[second], expected_version=initial),
                ]
            )

    async with session.begin():
        histories = await store.load_many([second.aggregate_id, first.aggregate_id])
        assert histories[first.aggregate_id] == []
        assert histories[second.aggregate_id] == [second]
        assert await reader.latest_position("11") == 1

        with pytest.raises(StreamNotFoundException):
            await store.load_many([first.aggregate_id, EntityIdValue(uuid4())])
