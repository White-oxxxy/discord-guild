from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.transactional_manager import TransactionalManager
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.event.member import (
    GuildMemberLeftDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.values.profile.base import DiscordProfile, MemberProfile
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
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
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberRoles,
    GuildMembershipEndedIntegrationEvent,
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.observations.member.handler import MemberObservedHandler
from src.infra.db.models.inbox import InboxMessageModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import member_update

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

    processor = InboxProcessor(inbox, manager, handler.handle, subscription=COMMAND)

    assert await processor.process_next() == expected


async def _published(outbox: Outbox) -> list[BaseIntegrationEvent]:
    events: list[BaseIntegrationEvent] = []

    while (event := await outbox.get_next_pending()) is not None:
        events.append(event)
        await outbox.mark_as_published(event.event_id)

    return events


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

        first_profile, first_member, latest_profile, latest_member = await _published(
            outbox
        )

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

        _, opened, closed, returned = await _published(outbox)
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

        first_profile, first_member, latest_profile, other_member = await _published(
            outbox
        )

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
    await _deliver(queue_request, snapshot)

    async with manager.transaction():
        _, first, repeated = await _published(outbox)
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
        await InboxProcessor(inbox, manager, fail, subscription=COMMAND).process_next()

    async with manager.transaction():
        assert await store.find_stream(MEMBER) is None
        assert await store.find_stream(PROFILE) is None
        assert await session.scalar(select(OutboxMessageModel.id)) is None
        assert (
            await session.scalar(select(InboxMessageModel.status))
            == MessageStatus.PENDING
        )

    processor = InboxProcessor(inbox, manager, handler.handle, subscription=COMMAND)

    assert await processor.process_next() == MessageStatus.PROCESSED

    async with manager.transaction():
        assert await store.find_stream(MEMBER) is not None
        assert await store.find_stream(PROFILE) is not None
        assert len(await _published(await queue_request.get(Outbox))) == 2
