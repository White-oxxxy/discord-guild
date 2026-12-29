from dataclasses import asdict, replace

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.domain.event_store.base import EventStore, SequenceEntry, StreamAppend
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import MemberKey
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.event_store.exception import EventStoreIntegrityException
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import (
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.models.projection import (
    ProjectionCheckpointModel,
    ProjectionTargetModel,
)
from src.infra.db.policies.stream import StreamKeyPolicy
from src.infra.db.session import WriteSession
from src.infra.projections.control.checkpoints import ProjectionCheckpoints
from src.infra.projections.control.recovery import ProjectionTargetRecovery
from src.infra.projections.control.types import MEMBER_HISTORY_GROUP, ProjectionGroup
from tests.factories.member_history import make_confirmation, make_discovery
from tests.factories.transaction import lost_commit_response

GROUP = MEMBER_HISTORY_GROUP


@pytest.mark.migrated_queue
async def test_member_delivery_and_replay_share_one_target_after_migrations(
    projection_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await projection_request.get(AsyncSession)
    directory = await projection_request.get(DirectoryObservationHandler)
    reader = await projection_request.get(MemberHistoryReader)
    guild = member_observed.guild_id

    await directory.handle(member_observed)
    assert await reader.latest_position(guild) > 0
    await session.rollback()

    async with session.begin():
        assert await reader.latest_position(guild) == 0
        assert await session.scalar(select(ProjectionCheckpointModel)) is None
        assert await session.scalar(select(ProjectionTargetModel)) is None

        await directory.handle(member_observed)
        head = await reader.latest_position(guild)
        assert head > 0
        history = await reader.read_page(guild, after=0, through=head, limit=head)

    async with session.begin():
        await directory.handle(member_observed)

    async with session.begin():
        assert await reader.latest_position(guild) == head
        assert (
            await reader.read_page(guild, after=0, through=head, limit=head) == history
        )
        assert (
            await session.scalar(select(ProjectionCheckpointModel.applied_position))
            == 0
        )
        assert (
            await session.scalars(select(ProjectionTargetModel.target_position))
        ).one() == head


@pytest.mark.migrated_queue
async def test_failed_target_insert_rolls_back_the_source_and_checkpoint(
    projection_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    session = await projection_request.get(AsyncSession)
    store = await projection_request.get(EventStore)
    first = make_discovery(member_key)

    async with session.begin():
        await session.execute(
            text(
                "ALTER TABLE projection_targets ADD CONSTRAINT reject_initial_target "
                "CHECK (target_position > 1)"
            )
        )

    with pytest.raises(EventStoreIntegrityException):
        async with session.begin():
            first.aggregate_id = await store.get_or_create_stream(
                StreamKeyPolicy.for_event(first)
            )
            await store.save([first], expected_version=AggregateVersion.initial())

    async with session.begin():
        assert await store.find_stream(StreamKeyPolicy.for_event(first)) is None
        assert await session.scalar(select(DomainEventModel)) is None
        assert await session.scalar(select(EventSequenceEntryModel)) is None
        assert await session.scalar(select(EventSequenceModel)) is None
        assert await session.scalar(select(ProjectionCheckpointModel)) is None
        assert await session.scalar(select(ProjectionTargetModel)) is None


async def test_batch_creates_one_target_per_guild_without_publishing(
    projection_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    session = await projection_request.get(AsyncSession)
    store = await projection_request.get(EventStore)
    streams = []

    async with session.begin():
        for key in (
            member_key,
            replace(member_key, guild_id=GuildDiscordIdValue("12")),
            replace(member_key, user_id=UserDiscordIdValue("23")),
        ):
            event = make_discovery(key)
            event.aggregate_id = await store.get_or_create_stream(
                StreamKeyPolicy.for_event(event)
            )
            streams.append(
                StreamAppend(
                    events=[event, make_confirmation(event)],
                    expected_version=AggregateVersion.initial(),
                )
            )

        entries = await store.save_batch(streams)

    assert [entry.position for entry in entries] == [1, 2, 3, 4, 1, 2]

    async with session.begin():
        checkpoint = ProjectionCheckpointModel
        target = ProjectionTargetModel
        checkpoints = select(checkpoint.sequence_key, checkpoint.applied_position)
        targets = select(target.sequence_key, target.target_position)

        assert (
            await session.execute(
                checkpoints.filter_by(**asdict(GROUP)).order_by(checkpoint.sequence_key)
            )
        ).all() == [("11", 0), ("12", 0)]
        assert (
            await session.execute(
                targets.filter_by(**asdict(GROUP)).order_by(target.sequence_key)
            )
        ).all() == [("11", 4), ("12", 2)]
        assert await session.scalar(select(OutboxMessageModel)) is None


async def test_savepoint_rollback_preserves_the_outer_target(
    projection_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    session = await projection_request.get(AsyncSession)
    store = await projection_request.get(EventStore)
    first = make_discovery(member_key)
    checkpoints = await projection_request.get(ProjectionCheckpoints)
    key = member_key.guild_id.value

    async with session.begin():
        first.aggregate_id = await store.get_or_create_stream(
            StreamKeyPolicy.for_event(first)
        )
        await store.save([first], expected_version=AggregateVersion.initial())
        savepoint = await session.begin_nested()
        await store.save(
            [make_confirmation(first)], expected_version=AggregateVersion(1)
        )
        current = await checkpoints.acquire(GROUP, key)
        assert current is not None
        assert current.target_position == 2
        await savepoint.rollback()

    async with session.begin():
        assert (
            await session.scalar(select(ProjectionCheckpointModel.applied_position))
            == 0
        )
        assert await session.scalar(select(ProjectionTargetModel.target_position)) == 1
        assert await session.scalar(select(EventSequenceModel.last_position)) == 1
        assert await store.load(first.aggregate_id) == [first]


async def test_serialization_retry_repeats_the_entire_append(
    projection_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    session = await projection_request.get(AsyncSession)
    store = await projection_request.get(EventStore)
    first = make_discovery(member_key)
    attempts: list[SequenceEntry] = []

    async def append() -> None:
        async with session.begin():
            first.aggregate_id = await store.get_or_create_stream(
                StreamKeyPolicy.for_event(first)
            )
            entries = await store.save(
                [first], expected_version=AggregateVersion.initial()
            )
            attempts.extend(entries)

            if len(attempts) == 1:
                await session.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )

    await TransactionRetry().run(append)

    assert [entry.position for entry in attempts] == [1, 1]
    assert attempts[0].id != attempts[1].id

    async with session.begin():
        assert (await session.scalars(select(EventSequenceEntryModel.id))).all() == [
            attempts[1].id
        ]
        assert await session.scalar(select(EventSequenceModel.last_position)) == 1
        assert (
            await session.scalar(select(ProjectionCheckpointModel.applied_position))
            == 0
        )
        assert await session.scalar(select(ProjectionTargetModel.target_position)) == 1
        assert await store.load(first.aggregate_id) == [first]


@pytest.mark.parametrize("committed", [True, False])
async def test_unknown_commit_keeps_facts_and_progress_together(
    projection_request: AsyncContainer,
    member_key: MemberKey,
    committed: bool,
) -> None:
    session = await projection_request.get(AsyncSession)
    store = await projection_request.get(EventStore)
    sessions = await projection_request.get(async_sessionmaker[WriteSession])
    first = make_discovery(member_key)

    with lost_commit_response(committed=committed):
        async with session.begin():
            first.aggregate_id = await store.get_or_create_stream(
                StreamKeyPolicy.for_event(first)
            )
            entries = await store.save(
                [first], expected_version=AggregateVersion.initial()
            )

    async with sessions.begin() as check:
        assert await check.scalar(select(DomainEventModel.event_id)) == (
            first.id if committed else None
        )
        assert await check.scalar(select(EventSequenceEntryModel.id)) == (
            entries[0].id if committed else None
        )
        assert await check.scalar(select(EventSequenceModel.last_position)) == (
            1 if committed else None
        )
        assert await check.scalar(
            select(ProjectionCheckpointModel.applied_position)
        ) == (0 if committed else None)
        assert await check.scalar(select(ProjectionTargetModel.target_position)) == (
            1 if committed else None
        )


@pytest.mark.parametrize("live_revision", [False, True])
async def test_existing_history_requires_a_proven_empty_projection(
    projection_request: AsyncContainer,
    member_key: MemberKey,
    live_revision: bool,
) -> None:
    session = await projection_request.get(AsyncSession)
    store = await projection_request.get(EventStore)
    reader = await projection_request.get(MemberHistoryReader)
    recovery = await projection_request.get(ProjectionTargetRecovery)
    first = make_discovery(member_key)
    key = member_key.guild_id.value

    async with session.begin():
        first.aggregate_id = await store.get_or_create_stream(
            StreamKeyPolicy.for_event(first)
        )
        original = await store.save(
            [first], expected_version=AggregateVersion.initial()
        )

    async with session.begin():
        await session.execute(delete(ProjectionCheckpointModel))
        await session.execute(delete(ProjectionTargetModel))

    expected = list(original)

    if live_revision:
        async with session.begin():
            revised = await store.save(
                [make_confirmation(first)], expected_version=AggregateVersion(1)
            )
            expected.extend(revised)
            assert await session.scalar(select(ProjectionCheckpointModel)) is None
            assert (
                await session.scalar(select(ProjectionTargetModel.target_position)) == 2
            )

    blocked = await recovery.process_page(GROUP, limit=1)
    assert blocked.missing_checkpoints == (key,)
    assert blocked.initialized == blocked.restored == 0

    async def confirm_empty(
        check: WriteSession, group: ProjectionGroup, keys: tuple[str, ...]
    ) -> tuple[str, ...]:
        assert check.in_transaction()
        assert group == GROUP
        assert keys == (key,)
        return keys

    restored = await recovery.process_page(GROUP, limit=1, find_empty=confirm_empty)
    assert restored.initialized == 1
    assert restored.restored == int(not live_revision)
    assert not restored.missing_checkpoints

    async with session.begin():
        checkpoints = await projection_request.get(ProjectionCheckpoints)
        history = await reader.read_page(key, after=0, through=2, limit=2)
        progress = await checkpoints.acquire(GROUP, key)
        assert progress is not None
        assert progress.applied_position == 0
        assert progress.target_position == len(expected)
        assert [item.event_id for item in history] == [entry.id for entry in expected]
        assert await session.scalar(select(OutboxMessageModel)) is None
