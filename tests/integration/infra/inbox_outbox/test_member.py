import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.event.member import (
    GuildMemberDiscoveredDomainEvent,
    GuildMemberLeftDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
)
from src.domain.event.profile import DiscordProfileDomainEvent
from src.domain.event_store.base import (
    AggregateType,
    EventStore,
    SequenceEntry,
    StreamAppend,
    StreamKey,
    StreamOpenResult,
)
from src.domain.event_store.exception import OptimisticLockException
from src.domain.values.member.base import MemberKey
from src.domain.values.profile.base import DiscordProfile, MemberProfile
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    ObservedDiscordProfile,
    ObservedMemberProfile,
    ObservedMemberRoles,
    ObservedProfileText,
)
from src.infra.adapters.message_broker.integration_events.discord_profile import (
    DiscordProfileSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildMemberRoleRecordedIntegrationEvent,
    GuildMembershipRecordedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberRoles,
    GuildMembershipEndedIntegrationEvent,
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.observations.member.handler import MemberObservedHandler
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import (
    AggregateStreamModel,
    EventSequenceEntryModel,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.history import observation
from tests.factories.observations import member_update
from tests.fixtures.inbox_outbox import process_after_rollback
from tests.ioc.database import engine_provider

type HistoryEvent = (
    GuildMembershipRecordedIntegrationEvent | GuildMemberRoleRecordedIntegrationEvent
)

COMMAND = InboxSubscription.COMMAND
MEMBER = StreamKey(
    aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
)
PROFILE = StreamKey(aggregate_type=AggregateType.DISCORD_PROFILE, entity_id="22")


async def _deliver(
    request: AsyncContainer,
    event: GuildMemberObservedIntegrationEvent,
    expected: MessageStatus = MessageStatus.PROCESSED,
) -> None:
    manager = await request.get(TransactionalManager)
    inbox = await request.get(Inbox)
    handler = await request.get(MemberObservedHandler)

    async with manager.transaction():
        await inbox.add(event, subscription=COMMAND)

    processor = InboxProcessor(
        inbox,
        manager,
        handler.handle,
        await request.get(InboxCandidateReader),
        selector=(await request.get(InboxSelectors)).command,
        subscription=COMMAND,
    )

    assert await processor.process_next() == expected


async def _published(
    outbox: Outbox,
) -> tuple[list[BaseIntegrationEvent], list[HistoryEvent]]:
    revisions: list[HistoryEvent] = []
    events: list[BaseIntegrationEvent] = []

    while (event := await outbox.get_next_pending()) is not None:
        if isinstance(
            event,
            (
                GuildMembershipRecordedIntegrationEvent,
                GuildMemberRoleRecordedIntegrationEvent,
            ),
        ):
            revisions.append(event)
        else:
            events.append(event)

        await outbox.mark_as_published(event.event_id)

    return events, revisions


async def test_partial_profiles_and_redelivery(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    outbox = await queue_request.get(Outbox)
    update = replace(
        member_update(member_observed),
        discord_profile=ObservedDiscordProfile(
            banner_hash=ObservedProfileText(value="global")
        ),
        member_profile=ObservedMemberProfile(
            nickname=ObservedProfileText(value=None),
            avatar_hash=ObservedProfileText(value="guild"),
        ),
        roles=ObservedMemberRoles(role_ids=()),
        joined_at=member_observed.observed_at - timedelta(days=1),
    )

    await _deliver(queue_request, member_observed)
    await _deliver(queue_request, update)
    await _deliver(queue_request, replace(member_observed, event_id=uuid4()))

    async with manager.transaction():
        member_id = await store.find_stream(MEMBER)
        profile_id = await store.find_stream(PROFILE)

        assert member_id is not None and profile_id is not None

        history = await store.load(member_id)
        member = GuildMemberAggregate.rehydrate(history)
        profile = DiscordProfileAggregate.rehydrate(await store.load(profile_id))

        assert member.joined_at == update.joined_at
        assert member.membership_id == history[0].id
        assert isinstance(history[4], MemberFactTimeConfirmedDomainEvent)
        assert member.profile == MemberProfile(nickname=None, avatar_hash="guild")
        assert profile.profile == DiscordProfile(
            username="alice", global_name=None, is_bot=False, banner_hash="global"
        )

        events, revisions = await _published(outbox)
        first_profile, first_member, latest_profile, latest_member = events

        assert [event.stream_position for event in revisions] == list(range(1, 7))
        opened, initial_a, initial_b, confirmed, removed_a, removed_b = revisions
        assert isinstance(opened, GuildMembershipRecordedIntegrationEvent)
        assert isinstance(confirmed, GuildMembershipRecordedIntegrationEvent)
        assert confirmed.fact_id == opened.fact_id == history[0].id
        assert confirmed.event_id != opened.event_id
        assert confirmed.revision == 2
        assert confirmed.occurred_at == update.joined_at
        assert confirmed.observation_id == member_observed.observation_id
        assert confirmed.supporting_observation_ids == (update.observation_id,)

        for initial, removed in ((initial_a, removed_a), (initial_b, removed_b)):
            assert isinstance(initial, GuildMemberRoleRecordedIntegrationEvent)
            assert isinstance(removed, GuildMemberRoleRecordedIntegrationEvent)
            assert initial.role_id == removed.role_id
            assert initial.action == "initial"
            assert removed.action == "removed"

        journal = await queue_request.get(MemberHistoryReader)
        stored = await journal.read_page("11", after=0, through=6, limit=6)

        for row, event in zip(stored, revisions, strict=True):
            assert row.event_id == event.event_id
            assert row.recorded_at == event.accurate_at
            assert row.aggregate_version == event.aggregate_version
            assert row.fact_id == event.fact_id

        assert isinstance(first_profile, DiscordProfileSnapshotIntegrationEvent)
        assert isinstance(latest_profile, DiscordProfileSnapshotIntegrationEvent)
        assert latest_profile.aggregate_version == 2
        assert (
            latest_profile.aggregate_id
            == first_profile.aggregate_id
            == str(profile_id.value)
        )
        assert latest_profile.username == "alice"
        assert latest_profile.is_bot is False
        assert latest_profile.banner_hash == "global"

        assert isinstance(first_member, GuildMemberSnapshotIntegrationEvent)
        assert isinstance(latest_member, GuildMemberSnapshotIntegrationEvent)
        assert (
            latest_member.membership_id
            == first_member.membership_id
            == member.membership_id
        )
        assert latest_member.aggregate_version == len(history)
        assert first_member.nickname == "Alice"
        assert latest_member.nickname is None
        assert latest_member.avatar_hash == "guild"
        assert latest_member.roles == GuildMemberRoles(role_ids=())


async def test_exit_and_reentry(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    outbox = await queue_request.get(Outbox)
    left = replace(member_update(member_observed), action="remove")
    rejoined = replace(member_update(left), action="add")

    for event in (member_observed, left, rejoined):
        await _deliver(queue_request, event)

    await _deliver(queue_request, replace(left, event_id=uuid4()))
    late = replace(
        member_update(rejoined), action="remove", stream_position=left.stream_position
    )
    await _deliver(queue_request, late, MessageStatus.FAILED)
    delayed = replace(
        member_update(rejoined), action="remove", observed_at=left.observed_at
    )
    await _deliver(queue_request, delayed, MessageStatus.FAILED)

    async with manager.transaction():
        stream_id = await store.find_stream(MEMBER)
        assert stream_id is not None

        history = await store.load(stream_id)
        member = GuildMemberAggregate.rehydrate(history)

        assert all(
            isinstance(event, MemberRoleEndedWithMembershipDomainEvent)
            for event in history[4:6]
        )
        assert isinstance(history[6], GuildMemberLeftDomainEvent)
        assert member.membership_id == history[7].id
        assert member.profile is None and member.roles is None

        events, revisions = await _published(outbox)
        _, opened, closed, returned = events
        assert [event.action for event in revisions] == [
            "joined",
            "initial",
            "initial",
            "membership_ended",
            "membership_ended",
            "left",
            "joined",
        ]
        assert revisions[5].fact_id == closed.event_id == history[6].id
        assert revisions[5].event_id != closed.event_id
        assert revisions[6].membership_id == history[7].id
        assert isinstance(opened, GuildMemberSnapshotIntegrationEvent)
        assert isinstance(closed, GuildMembershipEndedIntegrationEvent)
        assert isinstance(returned, GuildMemberSnapshotIntegrationEvent)
        assert closed.end_observed_at == left.observed_at
        assert closed.left_at is None
        assert closed.membership_id == opened.membership_id != returned.membership_id
        assert returned.roles is None and returned.nickname is None


async def test_global_profile_across_guilds(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    outbox = await queue_request.get(Outbox)
    other = replace(
        member_update(member_observed),
        guild_id="99",
        stream_position=1,
        discord_profile=ObservedDiscordProfile(
            username="old",
            avatar_hash=ObservedProfileText(value="avatar"),
            occurred_at=member_observed.observed_at - timedelta(seconds=1),
        ),
        member_profile=ObservedMemberProfile(nickname=ObservedProfileText(value="Bob")),
    )

    await _deliver(queue_request, member_observed)
    await _deliver(queue_request, other)

    async with manager.transaction():
        profile_id = await store.find_stream(PROFILE)
        assert profile_id is not None
        assert len(await store.load(profile_id)) == 2

        events, revisions = await _published(outbox)
        first_profile, first_member, latest_profile, other_member = events

        assert [(event.guild_id, event.stream_position) for event in revisions] == [
            ("11", 1),
            ("11", 2),
            ("11", 3),
            ("99", 1),
        ]

        assert isinstance(first_profile, DiscordProfileSnapshotIntegrationEvent)
        assert isinstance(latest_profile, DiscordProfileSnapshotIntegrationEvent)
        assert latest_profile.aggregate_id == first_profile.aggregate_id
        assert latest_profile.valid_from == first_profile.valid_from
        assert latest_profile.username == "alice"
        assert latest_profile.avatar_hash == "avatar"

        assert isinstance(first_member, GuildMemberSnapshotIntegrationEvent)
        assert isinstance(other_member, GuildMemberSnapshotIntegrationEvent)
        assert first_member.aggregate_id != other_member.aggregate_id
        assert first_member.nickname == "Alice"
        assert other_member.nickname == "Bob"


async def test_unchanged_member_in_sync(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    outbox = await queue_request.get(Outbox)
    snapshot = replace(
        member_update(member_observed),
        source="reconciliation",
        action="snapshot",
        delivery="import",
        sync_id=uuid4(),
        roles=member_observed.roles,
    )

    await _deliver(queue_request, member_observed)
    with (
        patch.object(outbox, "add", wraps=outbox.add) as single,
        patch.object(outbox, "add_many", wraps=outbox.add_many) as batch,
    ):
        await _deliver(queue_request, snapshot)
        single.assert_awaited_once()
        batch.assert_not_awaited()

    async with manager.transaction():
        events, revisions = await _published(outbox)
        _, first, repeated = events
        assert len(revisions) == 3
        assert isinstance(first, GuildMemberSnapshotIntegrationEvent)
        assert isinstance(repeated, GuildMemberSnapshotIntegrationEvent)
        assert first.aggregate_version == repeated.aggregate_version
        assert repeated.sync_id == snapshot.sync_id
        assert repeated.roles == first.roles
        assert repeated.nickname == first.nickname


async def test_rollback_both_streams_and_snapshots(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    handler = await queue_request.get(MemberObservedHandler)

    async with manager.transaction():
        await inbox.add(member_observed, subscription=COMMAND)

    async def fail(event: BaseIntegrationEvent) -> None:
        await handler.handle(event)
        raise RuntimeError("interrupted")

    with pytest.raises(RuntimeError, match="interrupted"):
        await InboxProcessor(
            inbox,
            manager,
            fail,
            await queue_request.get(InboxCandidateReader),
            selector=(await queue_request.get(InboxSelectors)).command,
            subscription=COMMAND,
        ).process_next()

    async with manager.transaction():
        assert await store.find_stream(MEMBER) is None
        assert await store.find_stream(PROFILE) is None
        assert await session.scalar(select(OutboxMessageModel.id)) is None
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PENDING
        )

    processor = InboxProcessor(
        inbox,
        manager,
        handler.handle,
        await queue_request.get(InboxCandidateReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=COMMAND,
    )

    assert await process_after_rollback(processor) == MessageStatus.PROCESSED

    async with manager.transaction():
        assert await store.find_stream(MEMBER) is not None
        assert await store.find_stream(PROFILE) is not None
        events, revisions = await _published(await queue_request.get(Outbox))
        assert len(events) == 2
        assert [event.stream_position for event in revisions] == [1, 2, 3]


async def test_confirmation_uses_event_store_without_prior_publication(
    queue_request: AsyncContainer,
    member_key: MemberKey,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    outbox = await queue_request.get(Outbox)
    observed = observation(member_key, 1)

    async with manager.transaction():
        stream = await store.get_or_create_stream(MEMBER)
        member = GuildMemberAggregate(id=stream)
        discovery = GuildMemberDiscoveredDomainEvent(
            aggregate_id=stream,
            observation=observed,
        )
        member.observe(discovery)
        await store.save(
            member.pull_events(),
            expected_version=member.loaded_version,
            observation_id=observed.observation_id,
        )

    confirmation = replace(
        member_update(member_observed),
        joined_at=observed.observed_at - timedelta(days=1),
    )
    await _deliver(queue_request, confirmation)

    async with manager.transaction():
        assert len(await store.load(stream)) == 2
        first, second = await journal.read_page("11", after=0, through=2, limit=2)
        assert first.action == "discovered"
        assert second.action == "joined"
        assert first.fact_id == second.fact_id == discovery.id
        assert second.revision == 2
        assert second.occurred_at == confirmation.joined_at

        _, published = await _published(outbox)
        assert [event.event_id for event in published] == [second.event_id]


async def test_unchanged_member_update_skips_publication(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    outbox = await queue_request.get(Outbox)
    await _deliver(queue_request, member_observed)
    update = replace(member_update(member_observed), roles=member_observed.roles)
    with (
        patch.object(outbox, "add", wraps=outbox.add) as single,
        patch.object(outbox, "add_many", wraps=outbox.add_many) as batch,
    ):
        await _deliver(queue_request, update)
        single.assert_not_awaited()
        batch.assert_not_awaited()


async def test_member_batch_conflict_defers_and_retries(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    session = await queue_request.get(AsyncSession)
    outbox = await queue_request.get(Outbox)
    store = await queue_request.get(EventStore)
    add_many = outbox.add_many
    event = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )

    async def duplicate(events: tuple[BaseIntegrationEvent, ...]) -> None:
        assert len(events) == 5
        await add_many((*events, events[0]))

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)

    with patch.object(outbox, "add_many", side_effect=duplicate):
        outcome = await processor.process_with_recovery(delay_ms=0)
        assert outcome in (DeferralOutcome.SAVED, DeferralOutcome.SKIPPED)

    row = InboxDeliveryModel
    state = select(
        row.status, row.failure_count, row.last_error_code, row.next_attempt_at
    ).where(row.subscription == COMMAND, row.event_id == event.event_id)
    async with session.begin():
        status, failures, code, retry_at = (await session.execute(state)).one()
        assert status == MessageStatus.PENDING
        if outcome is DeferralOutcome.SAVED:
            assert failures == 1
            assert code == "OutboxBatchIntegrityException"
            assert retry_at is not None
        else:
            assert failures == 0
            assert code is None
            assert retry_at is None

        assert await store.find_stream(MEMBER) is None
        assert await store.find_stream(PROFILE) is None
        assert await session.scalar(select(OutboxMessageModel.id)) is None

    assert await process_after_rollback(processor) == MessageStatus.PROCESSED
    assert await processor.process_next() is None

    async with session.begin():
        assert (await session.execute(state)).one() == (
            MessageStatus.PROCESSED,
            failures,
            None,
            None,
        )
        assert await store.find_stream(MEMBER) is not None
        assert await store.find_stream(PROFILE) is not None
        events, revisions = await _published(outbox)
        assert len(events) == 2
        assert [item.stream_position for item in revisions] == [1, 2, 3]


@pytest.mark.parametrize("conflict", [PROFILE, MEMBER])
async def test_member_and_profile_version_conflict_rolls_back_both(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    conflict: StreamKey,
) -> None:
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    outbox = await queue_request.get(Outbox)
    handler = await queue_request.get(MemberObservedHandler)
    save = store.save_batch

    async with session.begin():
        profile = await store.get_or_create_stream(PROFILE)
        member = await store.get_or_create_stream(MEMBER)

    async def concurrent_update(
        streams: list[StreamAppend], *, observation_id: UUID
    ) -> list[SequenceEntry]:
        assert observation_id == member_observed.observation_id
        assert [stream.events[0].aggregate_id for stream in streams] == [
            profile,
            member,
        ]
        assert all(stream.expected_version.value == 0 for stream in streams)
        changed = profile if conflict == PROFILE else member
        await session.execute(
            update(AggregateStreamModel)
            .where(AggregateStreamModel.aggregate_id == changed.value)
            .values(current_version=1)
        )
        return await save(streams, observation_id=observation_id)

    with (
        patch.object(store, "save_batch", side_effect=concurrent_update),
        pytest.raises(OptimisticLockException),
    ):
        async with session.begin():
            await handler.handle(member_observed)

    async with session.begin():
        for stream_id in (profile, member):
            assert (await store.get_current_agg_version(stream_id)).value == 0
            assert await store.load(stream_id) == []
        assert await session.scalar(select(EventSequenceEntryModel.id)) is None
        assert await session.scalar(select(OutboxMessageModel.id)) is None

    async with session.begin():
        await handler.handle(member_observed)
    async with session.begin():
        await handler.handle(member_observed)
        for stream_id in (profile, member):
            history = await store.load(stream_id)
            assert history
            assert (await store.get_current_agg_version(stream_id)).value == len(
                history
            )
            assert await store.has_observation(
                stream_id, member_observed.observation_id
            )

        events, revisions = await _published(outbox)
        assert [item.aggregate_id for item in events] == [
            str(profile.value),
            str(member.value),
        ]
        assert [item.stream_position for item in revisions] == [1, 2, 3]


def _other_guild(
    member_observed: GuildMemberObservedIntegrationEvent,
) -> GuildMemberObservedIntegrationEvent:
    identity = uuid4()
    later = member_observed.observed_at + timedelta(seconds=1)
    return replace(
        member_observed,
        event_id=uuid4(),
        aggregate_id=str(identity),
        observation_id=identity,
        guild_id="55",
        source_key="session-2:43",
        observed_at=later,
        accurate_at=later,
        discord_profile=ObservedDiscordProfile(username="alice_updated"),
    )


async def test_two_guilds_retry_shared_profile(
    queue_request: AsyncContainer,
    container: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    other = replace(MEMBER, guild_id="55")
    second = _other_guild(member_observed)
    identity = second.observation_id

    async with session.begin():
        profile = await store.get_or_create_stream(PROFILE)
        first_member = await store.get_or_create_stream(MEMBER)
        second_member = await store.get_or_create_stream(other)

    async def verify(committed: int) -> set[UUID]:
        async with session.begin():
            for stream, size in (
                (profile, committed),
                (first_member, 4),
                (second_member, 4 if committed == 2 else 0),
            ):
                assert (await store.get_current_agg_version(stream)).value == size
                history = await store.load(stream)
                assert [event.aggregate_version.value for event in history] == list(
                    range(1, size + 1)
                )

            history = await store.load(profile)
            expected = (member_observed.observation_id, identity)[:committed]
            for event, observation_id in zip(history, expected, strict=True):
                assert isinstance(event, DiscordProfileDomainEvent)
                assert event.observation.observation_id == observation_id

            state = DiscordProfileAggregate.rehydrate(history)
            assert state.profile is not None
            assert state.profile.username == (
                "alice" if committed == 1 else "alice_updated"
            )

            entries = list(await session.scalars(select(EventSequenceEntryModel)))
            assert sorted((row.sequence_key, row.position) for row in entries) == [
                (guild, position)
                for guild in ("11", "55")[:committed]
                for position in range(1, 4)
            ]

            ids = list(await session.scalars(select(OutboxMessageModel.event_id)))
            assert len(ids) == len(set(ids)) == committed * 5
            assert {row.id for row in entries} <= set(ids)
            return set(ids)

    ready = asyncio.Barrier(2)
    committed = asyncio.Event()
    attempts: list[int] = []
    original_ids: set[UUID] = set()

    async def write(event: GuildMemberObservedIntegrationEvent) -> None:
        async with (
            AsyncSession(migration_engine) as writer,
            container(context={AsyncSession: writer}) as request,
        ):
            repository = await request.get(EventStore)
            handler = await request.get(MemberObservedHandler)
            save = repository.save_batch

            async def synchronized_save(
                streams: list[StreamAppend], *, observation_id: UUID
            ) -> list[SequenceEntry]:
                assert observation_id == event.observation_id
                assert [len(stream.events) for stream in streams] == [1, 4]
                version = streams[0].expected_version.value
                assert streams[1].expected_version.value == 0

                if event is second:
                    assert version == len(attempts)
                    attempts.append(version)

                if version == 0:
                    await ready.wait()
                    if event is second:
                        await committed.wait()

                return await save(streams, observation_id=observation_id)

            async def apply() -> None:
                if event is second and attempts:
                    assert not writer.in_transaction()
                    original_ids.update(await verify(1))

                async with writer.begin():
                    await handler.handle(event)

            with patch.object(repository, "save_batch", new=synchronized_save):
                await TransactionRetry().run(apply)

            if event is member_observed:
                committed.set()

    async with asyncio.timeout(30), asyncio.TaskGroup() as group:
        group.create_task(write(member_observed))
        group.create_task(write(second))

    assert attempts == [0, 1]
    ids = await verify(2)
    assert original_ids < ids

    handler = await queue_request.get(MemberObservedHandler)
    for event in (member_observed, second):
        async with session.begin():
            await handler.handle(event)

    assert await verify(2) == ids


async def test_concurrent_profile_creation_through_inbox(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    store = await queue_request.get(EventStore)
    first = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    events = (first, _other_guild(first))
    ready = asyncio.Barrier(2)

    async with session.begin():
        assert await store.find_stream(PROFILE) is None
        for event in events:
            await inbox.add(event, subscription=COMMAND)

    async def consume(request: AsyncContainer) -> StreamOpenResult:
        repository = await request.get(EventStore)
        processor = await request.get(InboxProcessor)
        open_stream = repository.open_stream
        waiting = True
        result: StreamOpenResult | None = None

        async def open_together(key: StreamKey) -> StreamOpenResult:
            nonlocal waiting, result
            if key != PROFILE:
                return await open_stream(key)

            if waiting:
                waiting = False
                await ready.wait()

            result = await open_stream(key)
            return result

        with patch.object(repository, "open_stream", new=open_together):
            assert await process_after_rollback(processor) == MessageStatus.PROCESSED

        assert result is not None
        return result

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
        asyncio.timeout(30),
        asyncio.TaskGroup() as group,
    ):
        left = group.create_task(consume(queue_request))
        right = group.create_task(consume(request))

    assert left.result().created != right.result().created
    profile = left.result().aggregate_id
    assert right.result().aggregate_id == profile

    async def verify(deliveries: set[UUID]) -> set[UUID]:
        async with session.begin():
            row = InboxDeliveryModel
            states = (
                await session.execute(
                    select(row.event_id, row.status, row.failure_count).where(
                        row.subscription == COMMAND
                    )
                )
            ).all()
            assert set(states) == {
                (identity, MessageStatus.PROCESSED, 0) for identity in deliveries
            }

            assert await store.find_stream(PROFILE) == profile
            history = await store.load(profile)
            assert (
                len(history)
                == (await store.get_current_agg_version(profile)).value
                == 2
            )
            state = DiscordProfileAggregate.rehydrate(history)
            assert state.profile is not None
            assert state.profile.username == "alice_updated"

            for event in events:
                member = await store.find_stream(
                    replace(MEMBER, guild_id=event.guild_id)
                )
                assert member is not None
                assert (
                    len(await store.load(member))
                    == (await store.get_current_agg_version(member)).value
                    == 4
                )
                assert await store.has_observation(member, event.observation_id)
                assert await store.has_observation(profile, event.observation_id)

            entries = list(await session.scalars(select(EventSequenceEntryModel)))
            assert sorted(
                (entry.sequence_key, entry.position) for entry in entries
            ) == [
                (event.guild_id, position)
                for event in events
                for position in range(1, 4)
            ]
            ids = list(await session.scalars(select(OutboxMessageModel.event_id)))
            assert len(ids) == len(set(ids)) == 10
            assert {entry.id for entry in entries} <= set(ids)
            return set(ids)

    deliveries = {event.event_id for event in events}
    ids = await verify(deliveries)
    processor = await queue_request.get(InboxProcessor)

    for event in events:
        duplicate = replace(event, event_id=uuid4())
        deliveries.add(duplicate.event_id)
        async with session.begin():
            await inbox.add(duplicate, subscription=COMMAND)

        assert await processor.process_next() == MessageStatus.PROCESSED

    assert await processor.process_next() is None
    assert await verify(deliveries) == ids


async def test_profile_open_conflict_defers_inbox_delivery(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    store = await queue_request.get(EventStore)
    open_stream = store.open_stream
    attempts = 0

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)

    async def conflict(key: StreamKey) -> StreamOpenResult:
        nonlocal attempts
        result = await open_stream(key)
        if key == PROFILE:
            attempts += 1
            assert result.created
            raise OptimisticLockException()

        return result

    with patch.object(store, "open_stream", new=conflict):
        outcome = await processor.process_with_recovery(delay_ms=0)

    assert attempts == 1
    assert outcome in (DeferralOutcome.SAVED, DeferralOutcome.SKIPPED)
    row = InboxDeliveryModel
    async with session.begin():
        delivery = (
            await session.scalars(select(row).where(row.subscription == COMMAND))
        ).one()
        assert delivery.status == MessageStatus.PENDING
        if outcome == DeferralOutcome.SAVED:
            assert delivery.failure_count == 1
            assert delivery.last_error_code == "OptimisticLockException"
        else:
            assert delivery.failure_count == 0
            assert delivery.last_error_code is None

        assert await store.find_stream(PROFILE) is None
        assert await store.find_stream(MEMBER) is None
        assert await session.scalar(select(EventSequenceEntryModel.id)) is None
        assert await session.scalar(select(OutboxMessageModel.id)) is None

    assert await process_after_rollback(processor) == MessageStatus.PROCESSED
    assert await processor.process_next() is None

    async with session.begin():
        assert (
            await session.scalar(select(row.status).where(row.subscription == COMMAND))
            == MessageStatus.PROCESSED
        )
        assert await store.find_stream(PROFILE) is not None
        assert await store.find_stream(MEMBER) is not None
        assert len(set(await session.scalars(select(OutboxMessageModel.event_id)))) == 5
