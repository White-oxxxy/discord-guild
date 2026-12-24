import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from dishka import AsyncContainer
from sqlalchemy import delete, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.container import create_container
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.event.history import HistoryDomainEvent
from src.domain.event.member import (
    EmptyRolesDiscoveredDomainEvent,
    GuildMemberJoinedDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
)
from src.domain.event.role import GuildRoleDeletedDomainEvent
from src.domain.event_store.base import (
    AggregateType,
    EventStore,
    StreamKey,
    StreamOpenResult,
)
from src.domain.event_store.exception import (
    CorruptedStreamException,
    InvalidEventBatchException,
    OptimisticLockException,
    StreamNotFoundException,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.profile import DiscordProfileEventFactory
from src.domain.factories.role import GuildRoleEventFactory
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.coverage.base import HistoryGap
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild_role.base import RoleDetails, RoleKey
from src.domain.values.member.base import MemberKey
from src.domain.values.profile.base import DiscordProfile, MemberProfile
from src.infra.adapters.event_store.exception import EventStoreIntegrityException
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.policies.stream import StreamKeyPolicy
from tests.factories.event_store import make_event_model, make_stream
from tests.factories.events import make_event
from tests.factories.history import (
    observation,
    profile_observation,
    role_observation,
    roles,
)

MEMBER = StreamKey(
    aggregate_type=AggregateType.GUILD_MEMBER,
    guild_id="11",
    entity_id="22",
)
ROLE = StreamKey(
    aggregate_type=AggregateType.GUILD_ROLE,
    guild_id="11",
    entity_id="33",
)
PROFILE = StreamKey(aggregate_type=AggregateType.DISCORD_PROFILE, entity_id="22")


@pytest.fixture
async def session(migration_engine: AsyncEngine) -> AsyncIterator[AsyncSession]:
    await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")

    async with AsyncSession(migration_engine, expire_on_commit=False) as session:
        yield session


@pytest.fixture
async def store(
    container: AsyncContainer,
    session: AsyncSession,
) -> AsyncIterator[EventStore]:
    async with container(context={AsyncSession: session}) as request:
        yield await request.get(EventStore)


async def test_stream_constraints(session: AsyncSession) -> None:
    streams = [
        make_stream(AggregateType.DISCORD_PROFILE, '["22"]'),
        make_stream(AggregateType.GUILD_MEMBER, '["11","22"]'),
        make_stream(AggregateType.GUILD_MEMBER, '["33","22"]'),
        make_stream(AggregateType.GUILD_HISTORY_COVERAGE, '["11","membership"]'),
        make_stream(AggregateType.GUILD_HISTORY_COVERAGE, '["11","member_roles"]'),
    ]

    async with session.begin():
        session.add_all(streams)

    assert all(stream.current_version == 0 for stream in streams)

    with pytest.raises(IntegrityError):
        async with session.begin():
            session.add(make_stream())


async def test_observation_can_produce_multiple_events(session: AsyncSession) -> None:
    stream = make_stream()
    observation_id = uuid4()
    joined = make_event_model(stream.aggregate_id, observation_id=observation_id)
    roles = make_event_model(
        stream.aggregate_id,
        version=2,
        observation_id=observation_id,
    )
    roles.event_type = EmptyRolesDiscoveredDomainEvent.event_name
    roles.payload = {"roles": []}

    async with session.begin():
        stream.current_version = 2
        session.add(stream)
        await session.flush()

        session.add_all([roles, joined])

    session.expunge_all()

    statement = (
        select(DomainEventModel)
        .where(
            DomainEventModel.observation_id == observation_id,
            DomainEventModel.aggregate_id == stream.aggregate_id,
        )
        .order_by(DomainEventModel.aggregate_version)
    )
    events = (await session.scalars(statement)).all()

    assert [event.event_id for event in events] == [joined.event_id, roles.event_id]
    assert [event.payload for event in events] == [joined.payload, roles.payload]
    assert all(event.recorded_at.tzinfo is not None for event in events)


async def test_event_identity(session: AsyncSession) -> None:
    stream = make_stream()
    another = make_stream(stream_key='["33","22"]')
    event = make_event_model(stream.aggregate_id)
    other_event = make_event_model(another.aggregate_id)
    duplicate = make_event_model(another.aggregate_id, version=2)
    duplicate.event_id = event.event_id

    async with session.begin():
        stream.current_version = 1
        another.current_version = 1
        session.add_all([stream, another])
        await session.flush()

        session.add_all([event, other_event])

    session.expunge(event)

    with pytest.raises(IntegrityError):
        async with session.begin():
            session.add(make_event_model(stream.aggregate_id))

    with pytest.raises(IntegrityError):
        async with session.begin():
            session.add(duplicate)


async def test_event_requires_existing_stream(session: AsyncSession) -> None:
    with pytest.raises(IntegrityError):
        async with session.begin():
            session.add(make_event_model(uuid4()))


async def test_negative_stream_version(session: AsyncSession) -> None:
    stream = make_stream()
    stream.current_version = -1

    with pytest.raises(IntegrityError):
        async with session.begin():
            session.add(stream)


@pytest.mark.parametrize(
    ("version", "schema_version"),
    [(-1, 1), (1, 0)],
)
async def test_invalid_event_version(
    session: AsyncSession,
    version: int,
    schema_version: int,
) -> None:
    stream = make_stream()

    async with session.begin():
        session.add(stream)

    event = make_event_model(stream.aggregate_id, version=version)
    event.schema_version = schema_version

    with pytest.raises(IntegrityError):
        async with session.begin():
            session.add(event)


async def test_stream_identity(store: EventStore) -> None:
    assert await store.find_stream(MEMBER) is None

    with pytest.raises(StreamNotFoundException):
        await store.load(EntityIdValue(uuid4()))

    stream_id = await store.get_or_create_stream(MEMBER)

    assert await store.get_or_create_stream(MEMBER) == stream_id
    assert await store.find_stream(MEMBER) == stream_id
    assert await store.load(stream_id) == []
    assert await store.get_current_agg_version(stream_id) == AggregateVersion.initial()

    other = StreamKey(
        aggregate_type=AggregateType.GUILD_MEMBER,
        guild_id="33",
        entity_id="22",
    )

    assert await store.get_or_create_stream(other) != stream_id
    assert await store.get_or_create_stream(PROFILE) != stream_id


async def test_open_stream_reports_only_its_own_insert(
    store: EventStore,
    session: AsyncSession,
) -> None:
    async with session.begin():
        created = await store.open_stream(MEMBER)
        assert created.created
        existing = await store.open_stream(MEMBER)
        assert existing == StreamOpenResult(
            aggregate_id=created.aggregate_id, created=False
        )
        assert await store.get_or_create_stream(MEMBER) == created.aggregate_id

    async with session.begin():
        assert await store.open_stream(MEMBER) == existing
        assert await store.load(existing.aggregate_id) == []
        assert (await store.open_stream(PROFILE)).created


async def test_concurrent_open_stream(
    container: AsyncContainer,
    session: AsyncSession,
    store: EventStore,
) -> None:
    barrier = asyncio.Barrier(2)

    async def open_once() -> StreamOpenResult:
        async with (
            AsyncSession(session.bind) as writer,
            container(context={AsyncSession: writer}) as request,
        ):
            repository = await request.get(EventStore)

            async def attempt() -> StreamOpenResult:
                async with writer.begin():
                    return await repository.open_stream(MEMBER)

            await barrier.wait()
            return await TransactionRetry().run(attempt)

    async with asyncio.timeout(30):
        first, second = await asyncio.gather(open_once(), open_once())

    assert first.created != second.created
    assert first.aggregate_id == second.aggregate_id == await store.find_stream(MEMBER)


async def test_open_stream_rechecks_creation_after_serialization_failure(
    container: AsyncContainer,
    session: AsyncSession,
    store: EventStore,
) -> None:
    attempts: list[StreamOpenResult] = []
    competing: list[StreamOpenResult] = []

    async def attempt() -> StreamOpenResult:
        if len(attempts) == 1:
            async with (
                AsyncSession(session.bind) as writer,
                container(context={AsyncSession: writer}) as request,
                writer.begin(),
            ):
                other = await request.get(EventStore)
                competing.append(await other.open_stream(MEMBER))

        async with session.begin():
            result = await store.open_stream(MEMBER)
            attempts.append(result)

            if len(attempts) == 1:
                await session.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )

            return result

    result = await TransactionRetry().run(attempt)
    assert len(attempts) == 2
    assert attempts[0].created and competing[0].created
    assert attempts[0].aggregate_id != competing[0].aggregate_id
    assert result == StreamOpenResult(
        aggregate_id=competing[0].aggregate_id, created=False
    )
    assert await store.find_stream(MEMBER) == result.aggregate_id


async def test_member_history_and_reentry(
    store: EventStore,
    session: AsyncSession,
    member_key: MemberKey,
) -> None:
    stream_id = await store.get_or_create_stream(MEMBER)
    member = GuildMemberAggregate(id=stream_id)
    first = observation(member_key, 1)
    profile = MemberProfile(nickname="Alice", avatar_hash=None)

    for event in MemberEventFactory.from_observation(
        member,
        first,
        joined=True,
        roles=roles("33"),
        profile=profile,
    ):
        member.observe(event)

    opening = member.pull_events()
    await store.save(
        opening,
        expected_version=member.loaded_version,
        observation_id=first.observation_id,
    )
    await session.commit()

    assert await store.has_observation(stream_id, first.observation_id)
    assert not await store.has_observation(stream_id, uuid4())

    restored = GuildMemberAggregate.rehydrate(await store.load(stream_id))

    assert restored.membership_id == opening[0].id
    assert restored.roles == roles("33")
    assert restored.profile == profile
    assert not restored.pull_events()

    for event in MemberEventFactory.departure(
        restored,
        observation(member_key, 2),
        opening[0].id,
    ):
        restored.observe(event)

    for event in MemberEventFactory.from_observation(
        restored,
        observation(member_key, 3),
        joined=True,
    ):
        restored.observe(event)

    changes = restored.pull_events()
    await store.save(changes, expected_version=restored.loaded_version)
    await session.commit()

    history = await store.load(stream_id)
    current = GuildMemberAggregate.rehydrate(history)

    assert history == opening + changes
    assert current.membership_id == changes[-1].id
    assert current.membership_id != opening[0].id
    assert current.roles is None
    assert current.profile is None
    assert current.loaded_version == await store.get_current_agg_version(stream_id)
    assert (
        await store.load(stream_id, through_version=restored.loaded_version) == opening
    )


async def test_partial_profile_updates(
    store: EventStore,
    session: AsyncSession,
) -> None:
    stream_id = await store.get_or_create_stream(PROFILE)
    profile = DiscordProfileAggregate(id=stream_id)

    for position, changes in enumerate(
        [
            DiscordProfile(username="alice", avatar_hash="old", is_bot=False),
            DiscordProfile(avatar_hash=None),
        ],
        start=1,
    ):
        profile.observe(
            DiscordProfileEventFactory.from_observation(
                profile,
                profile_observation(position),
                changes,
            )
        )

    events = profile.pull_events()
    await store.save(events, expected_version=profile.loaded_version)
    await session.commit()

    restored = DiscordProfileAggregate.rehydrate(await store.load(stream_id))

    assert restored.profile == DiscordProfile(
        username="alice",
        avatar_hash=None,
        is_bot=False,
    )

    await session.execute(
        delete(DomainEventModel).where(DomainEventModel.aggregate_version == 2)
    )

    assert (
        await store.load(stream_id, through_version=AggregateVersion(1)) == events[:1]
    )

    with pytest.raises(CorruptedStreamException):
        await store.load(stream_id)


@pytest.mark.parametrize("created", [True, False])
async def test_role_history(
    store: EventStore,
    session: AsyncSession,
    role_key: RoleKey,
    created: bool,
) -> None:
    stream_id = await store.get_or_create_stream(ROLE)
    other_id = await store.get_or_create_stream(replace(ROLE, guild_id="44"))

    assert stream_id != other_id
    assert await store.find_stream(ROLE) == stream_id

    role = GuildRoleAggregate(id=stream_id)
    first = role_observation(role_key, 1)
    initial = RoleDetails(name="Mods", position=3, color=0xFF00, permissions=2**65 + 1)
    role.observe(
        GuildRoleEventFactory.from_observation(role, first, initial, created=created)
    )
    opening = role.pull_events()

    await store.save(
        opening,
        expected_version=role.loaded_version,
        observation_id=first.observation_id,
    )
    await session.commit()

    assert await store.has_observation(stream_id, first.observation_id)
    assert not await store.has_observation(other_id, first.observation_id)
    assert await store.load(other_id) == []

    restored = GuildRoleAggregate.rehydrate(await store.load(stream_id))
    restored.observe(
        GuildRoleEventFactory.from_observation(
            restored, first, initial, created=created
        )
    )

    assert restored.pull_events() == []
    assert restored.details == initial

    restored.observe(
        GuildRoleEventFactory.from_observation(
            restored,
            role_observation(role_key, 4),
            RoleDetails(name="Staff", position=0),
        )
    )

    last = role_observation(role_key, 6)
    deleted_at = last.observed_at - timedelta(seconds=1)
    restored.observe(
        GuildRoleDeletedDomainEvent(
            aggregate_id=stream_id,
            observation=replace(last, occurred_at=deleted_at),
        )
    )
    changes = restored.pull_events()

    await store.save(changes, expected_version=restored.loaded_version)
    await session.commit()

    before_deletion = GuildRoleAggregate.rehydrate(
        await store.load(stream_id, through_version=AggregateVersion(2))
    )

    assert before_deletion.details == replace(initial, name="Staff", position=0)
    assert before_deletion.deleted_at is None

    history = await store.load(stream_id)
    current = GuildRoleAggregate.rehydrate(history)

    assert history == opening + changes
    assert current.key == role_key
    assert current.details == before_deletion.details
    assert current.deleted_at == deleted_at
    assert current.loaded_version == AggregateVersion(3)
    assert current.pull_events() == []


async def test_role_version_conflict_rolls_back_observation(
    store: EventStore,
    session: AsyncSession,
    role_key: RoleKey,
) -> None:
    stream_id = await store.get_or_create_stream(ROLE)
    await session.commit()

    role = GuildRoleAggregate(id=stream_id)
    observed = role_observation(role_key, 1)
    role.observe(
        GuildRoleDeletedDomainEvent(aggregate_id=stream_id, observation=observed)
    )
    events = role.pull_events()

    with pytest.raises(OptimisticLockException):
        async with session.begin():
            await store.save(
                events,
                expected_version=role.loaded_version,
                observation_id=observed.observation_id,
            )
            await store.save(events, expected_version=role.loaded_version)

    assert await store.get_current_agg_version(stream_id) == AggregateVersion.initial()
    assert not await store.has_observation(stream_id, observed.observation_id)
    assert await store.load(stream_id) == []


async def test_coverage_with_open_gap(
    store: EventStore,
    session: AsyncSession,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    gap: HistoryGap,
) -> None:
    key = StreamKeyPolicy.for_event(coverage_event)
    stream_id = await store.get_or_create_stream(key)
    coverage = GuildHistoryCoverageAggregate(id=stream_id)
    coverage_event.aggregate_id = stream_id
    coverage_event.gap = gap
    coverage.observe(coverage_event)

    await store.save(coverage.pull_events(), expected_version=coverage.loaded_version)
    await session.commit()

    restored = GuildHistoryCoverageAggregate.rehydrate(await store.load(stream_id))

    assert restored.key == coverage.key
    assert restored.gaps == {gap.gap_id: gap}
    assert restored.checkpoint == coverage.checkpoint


async def test_invalid_batch_leaves_version_unchanged(store: EventStore) -> None:
    stream_id = await store.get_or_create_stream(PROFILE)
    event = make_event(GuildMemberJoinedDomainEvent)
    event.aggregate_id = stream_id
    event.aggregate_version = AggregateVersion(1)

    with pytest.raises(InvalidEventBatchException):
        await store.save([event], expected_version=AggregateVersion.initial())

    event.aggregate_id = await store.get_or_create_stream(MEMBER)
    event.aggregate_version = AggregateVersion(2)

    with pytest.raises(InvalidEventBatchException):
        await store.save([event], expected_version=AggregateVersion.initial())

    assert await store.load(stream_id) == []
    assert await store.load(event.aggregate_id) == []


@pytest.mark.parametrize(
    ("key", "event_type"),
    [
        (MEMBER, GuildMemberJoinedDomainEvent),
        (ROLE, GuildRoleDeletedDomainEvent),
    ],
)
async def test_corrupted_stream_key(
    store: EventStore,
    session: AsyncSession,
    key: StreamKey,
    event_type: type[HistoryDomainEvent],
) -> None:
    stream_id = await store.get_or_create_stream(key)
    event = make_event(event_type)
    event.aggregate_id = stream_id
    event.aggregate_version = AggregateVersion(1)
    await store.save([event], expected_version=AggregateVersion.initial())

    await session.execute(
        update(AggregateStreamModel)
        .where(AggregateStreamModel.aggregate_id == stream_id.value)
        .values(stream_key='["11","99"]')
    )

    with pytest.raises(CorruptedStreamException):
        await store.load(stream_id)


async def test_missing_revision_target(
    store: EventStore,
    session: AsyncSession,
    event_models: DomainEventModelMapper,
) -> None:
    stream_id = await store.get_or_create_stream(MEMBER)
    event = make_event(MemberFactTimeConfirmedDomainEvent)
    event.aggregate_id = stream_id
    event.aggregate_version = AggregateVersion(1)

    with pytest.raises(InvalidEventBatchException):
        await store.save([event], expected_version=AggregateVersion.initial())

    assert await store.load(stream_id) == []

    session.add(event_models.to_orm(event))
    await session.execute(
        update(AggregateStreamModel)
        .where(AggregateStreamModel.aggregate_id == stream_id.value)
        .values(current_version=1)
    )

    with pytest.raises(CorruptedStreamException):
        await store.load(stream_id)


async def test_duplicate_event_id_rolls_back_version(
    store: EventStore,
    session: AsyncSession,
) -> None:
    stream_id = await store.get_or_create_stream(MEMBER)
    event = make_event(GuildMemberJoinedDomainEvent)
    event.aggregate_id = stream_id
    event.aggregate_version = AggregateVersion(1)
    await store.save([event], expected_version=AggregateVersion.initial())
    await session.commit()

    event.aggregate_version = AggregateVersion(2)

    with pytest.raises(EventStoreIntegrityException):
        async with session.begin():
            await store.save([event], expected_version=AggregateVersion(1))

    assert await store.get_current_agg_version(stream_id) == AggregateVersion(1)
    assert len(await store.load(stream_id)) == 1


async def test_version_conflict_rolls_back_request(
    migration_engine: AsyncEngine,
) -> None:
    await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")

    async with create_container() as app:
        async with app() as request:
            store = await request.get(EventStore)
            manager = await request.get(TransactionalManager)

            async with manager.transaction():
                stream_id = await store.get_or_create_stream(MEMBER)

            event = make_event(GuildMemberJoinedDomainEvent)
            event.aggregate_id = stream_id
            event.aggregate_version = AggregateVersion(1)

            with pytest.raises(OptimisticLockException):
                async with manager.transaction():
                    await store.get_or_create_stream(PROFILE)
                    await store.save(
                        [event], expected_version=AggregateVersion.initial()
                    )
                    await store.save(
                        [event], expected_version=AggregateVersion.initial()
                    )

        async with app() as request:
            reader = await request.get(EventStore)

            assert reader is not store
            assert await reader.find_stream(PROFILE) is None
            assert await reader.load(stream_id) == []


async def test_concurrent_append(
    container: AsyncContainer,
    store: EventStore,
    session: AsyncSession,
) -> None:
    stream_id = await store.get_or_create_stream(MEMBER)
    await session.commit()
    barrier = asyncio.Barrier(2)

    async def append() -> bool:
        async with (
            AsyncSession(session.bind) as writer,
            container(context={AsyncSession: writer}) as request,
        ):
            repository = await request.get(EventStore)
            event = make_event(GuildMemberJoinedDomainEvent)
            event.aggregate_id = stream_id
            event.aggregate_version = AggregateVersion(1)
            await barrier.wait()

            try:
                async with writer.begin():
                    await repository.save(
                        [event],
                        expected_version=AggregateVersion.initial(),
                    )
            except OptimisticLockException:
                return False
            except DBAPIError as err:
                if getattr(err.orig, "sqlstate", None) != "40001":
                    raise

                return False

            return True

    results = await asyncio.gather(append(), append())

    assert sum(results) == 1
    assert len(await store.load(stream_id)) == 1
