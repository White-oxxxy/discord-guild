import asyncio
from dataclasses import dataclass, replace
from datetime import timedelta
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.factories.member import MemberEventFactory
from src.domain.values.member.base import Delivery, MemberKey, MemberObservation, Source
from src.domain.values.profile.base import MemberProfile
from src.infra.adapters.inbox_outbox.convertors.contracts import IntegrationEventTypeMap
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageAlreadyExistException,
    InboxMessageConflictException,
    InboxMessageNotFoundException,
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxMessageAlreadyExistException,
    OutboxMessageNotFoundException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.history import roles
from tests.factories.observations import member_update
from tests.fixtures.inbox_outbox import process_after_rollback

COMMAND = InboxSubscription.COMMAND


async def test_versioned_database_round_trip(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    @dataclass(
        frozen=True,
        slots=True,
        kw_only=True,
    )
    class SnapshotV2(GuildMemberSnapshotIntegrationEvent):
        event_version: int = 2

    contracts = await queue_request.get(IntegrationEventTypeMap)
    contracts.register_outgoing(SnapshotV2)

    session = await queue_request.get(AsyncSession)
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    outbox = await queue_request.get(Outbox)
    snapshot = SnapshotV2(
        aggregate_id=member_snapshot.aggregate_id,
        aggregate_version=2,
        guild_id=member_snapshot.guild_id,
        user_id=member_snapshot.user_id,
        membership_id=member_snapshot.membership_id,
        valid_from=member_snapshot.valid_from,
    )

    async with manager.transaction():
        await inbox.add(member_observed, subscription=COMMAND)
        await outbox.add(member_snapshot)
        await outbox.add(snapshot)

    async with manager.transaction():
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PENDING
        )
        versions = await session.scalars(select(OutboxMessageModel.event_version))
        assert sorted(versions) == [1, 2]

        assert await inbox.to_processed(subscription=COMMAND) == [member_observed]
        assert await inbox.to_processed(subscription=COMMAND) == []

        events = await outbox.to_publish()

        assert sorted(events, key=lambda event: event.event_version) == [
            member_snapshot,
            snapshot,
        ]
        assert await outbox.to_publish() == []

        await inbox.mark_as_processed(member_observed.event_id, subscription=COMMAND)

        for event in events:
            await outbox.mark_as_published(event.event_id)


async def test_duplicate_delivery_per_subscription(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)

    async with manager.transaction():
        await inbox.add(member_observed, subscription=COMMAND)

    with pytest.raises(InboxMessageConflictException):
        async with manager.transaction():
            await inbox.add(
                replace(member_observed, source_key="other"),
                subscription=InboxSubscription.PROJECTION,
            )

    session = await queue_request.get(AsyncSession)
    async with manager.transaction():
        await inbox.add(member_observed, subscription=InboxSubscription.PROJECTION)
        assert (
            await session.scalars(select(InboxMessageModel.event_id))
        ).one() == member_observed.event_id
        assert set(await session.scalars(select(InboxDeliveryModel.subscription))) == {
            COMMAND,
            InboxSubscription.PROJECTION,
        }

    with pytest.raises(InboxMessageAlreadyExistException):
        async with manager.transaction():
            await inbox.add(member_observed, subscription=COMMAND)

    async with manager.transaction():
        assert await inbox.get_next_pending(subscription=COMMAND) == member_observed
        await inbox.mark_as_processed(member_observed.event_id, subscription=COMMAND)

        assert await inbox.get_next_pending(subscription=COMMAND) is None
        assert (
            await inbox.get_next_pending(subscription=InboxSubscription.PROJECTION)
            == member_observed
        )

        await inbox.mark_as_failed(
            member_observed.event_id,
            subscription=InboxSubscription.PROJECTION,
        )

    with pytest.raises(InboxMessageNotFoundException):
        async with manager.transaction():
            await inbox.mark_as_failed(member_observed.event_id, subscription=COMMAND)


async def test_outbox_delivery_order(
    queue_request: AsyncContainer,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    outbox = await queue_request.get(Outbox)
    session = await queue_request.get(AsyncSession)
    second = replace(
        member_snapshot,
        event_id=uuid4(),
        aggregate_version=2,
        accurate_at=member_snapshot.accurate_at + timedelta(seconds=1),
    )
    other = replace(
        second,
        event_id=uuid4(),
        aggregate_id=str(uuid4()),
        user_id="55",
        membership_id=uuid4(),
        accurate_at=second.accurate_at + timedelta(seconds=1),
    )

    async with manager.transaction():
        await outbox.add(second)
        await outbox.add(member_snapshot)
        await outbox.add(other)

    with pytest.raises(OutboxMessageAlreadyExistException):
        async with manager.transaction():
            await outbox.add(member_snapshot)

    with pytest.raises(OutboxMessageNotFoundException):
        async with manager.transaction():
            await outbox.mark_as_published(member_snapshot.event_id)

    async with manager.transaction():
        assert await outbox.get_next_pending() == member_snapshot
        assert await outbox.get_next_pending() == other
        assert await outbox.get_next_pending() is None

        await outbox.mark_as_failed(other.event_id)
        await outbox.mark_as_published(member_snapshot.event_id)

        assert await outbox.get_next_pending() == second
        await outbox.mark_as_published(second.event_id)

    async with manager.transaction():
        assert await outbox.get_next_pending() is None

        result = await session.scalars(
            select(OutboxMessageModel).order_by(OutboxMessageModel.event_created_at)
        )
        first_row, second_row, failed = result.all()

        assert first_row.status == second_row.status == MessageStatus.PUBLISHED
        assert first_row.published_at is not None
        assert failed.status == MessageStatus.FAILED
        assert failed.published_at is None


async def test_inbox_event_store_outbox_atomicity(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
    member_key: MemberKey,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    store = await queue_request.get(EventStore)
    outbox = await queue_request.get(Outbox)
    session = await queue_request.get(AsyncSession)
    key = StreamKey(
        aggregate_type=AggregateType.GUILD_MEMBER,
        guild_id=member_observed.guild_id,
        entity_id=member_observed.user_id,
    )

    async with manager.transaction():
        await inbox.add(member_observed, subscription=COMMAND)

    async def save(event: BaseIntegrationEvent) -> None:
        assert event == member_observed

        member = GuildMemberAggregate(id=await store.get_or_create_stream(key))
        observed = MemberObservation(
            key=member_key,
            position=member_observed.stream_position,
            observation_id=member_observed.observation_id,
            source=Source(member_observed.source),
            delivery=Delivery(member_observed.delivery),
            observed_at=member_observed.observed_at,
        )

        for change in MemberEventFactory.from_observation(
            member,
            observed,
            joined=True,
            roles=roles("33", "44"),
            profile=MemberProfile(nickname="Alice"),
        ):
            member.observe(change)

        assert member.membership_id is not None

        await store.save(
            member.pull_events(),
            expected_version=member.loaded_version,
            observation_id=observed.observation_id,
        )

        await outbox.add(
            replace(
                member_snapshot,
                aggregate_id=str(member.id.value),
                aggregate_version=member.current_version.value,
                membership_id=member.membership_id,
            )
        )

    async def retry(event: BaseIntegrationEvent) -> None:
        await save(event)
        raise RuntimeError("try again")

    with pytest.raises(RuntimeError, match="try again"):
        await InboxProcessor(
            inbox,
            manager,
            retry,
            await queue_request.get(InboxCandidateReader),
            selector=(await queue_request.get(InboxSelectors)).command,
            subscription=COMMAND,
        ).process_next()

    async with manager.transaction():
        assert await store.find_stream(key) is None
        assert await session.scalar(select(OutboxMessageModel.id)) is None
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PENDING
        )

    processor = InboxProcessor(
        inbox,
        manager,
        save,
        await queue_request.get(InboxCandidateReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=COMMAND,
    )

    assert await process_after_rollback(processor) == MessageStatus.PROCESSED
    assert await processor.process_next() is None

    async with manager.transaction():
        stream_id = await store.find_stream(key)

        assert stream_id is not None
        assert await store.has_observation(stream_id, member_observed.observation_id)

        history = await store.load(stream_id)
        snapshot = await outbox.get_next_pending()

        assert len(history) == 4
        assert isinstance(snapshot, GuildMemberSnapshotIntegrationEvent)
        assert snapshot.aggregate_version == len(history)
        assert snapshot.membership_id == history[0].id
        assert snapshot.aggregate_id == str(stream_id.value)
        assert await session.scalar(select(InboxDeliveryModel.processed_at)) is not None

        await outbox.mark_as_published(snapshot.event_id)


async def test_locked_message_is_not_claimed_twice(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)

    async with manager.transaction():
        await inbox.add(member_observed, subscription=COMMAND)
        await inbox.add(member_observed, subscription=InboxSubscription.PROJECTION)

    async with create_container() as app, app() as request:
        other = await request.get(Inbox)
        other_manager = await request.get(TransactionalManager)

        async with manager.transaction():
            assert await inbox.get_next_pending(subscription=COMMAND) == member_observed

            async with asyncio.timeout(10), other_manager.transaction():
                assert await other.get_next_pending(subscription=COMMAND) is None
                projection = InboxSubscription.PROJECTION
                assert (
                    await other.get_next_pending(subscription=projection)
                    == member_observed
                )
                await other.mark_as_failed(
                    member_observed.event_id,
                    subscription=projection,
                    retry_key="waiting",
                )

            await inbox.mark_as_processed(
                member_observed.event_id, subscription=COMMAND
            )

    async with manager.transaction():
        assert not await inbox.requeue_waiting("waiting", subscription=COMMAND)
        assert await inbox.requeue_waiting("waiting", subscription=projection)
        assert await inbox.get_next_pending(subscription=COMMAND) is None
        assert await inbox.get_next_pending(subscription=projection) == member_observed


async def test_rejection_discards_handler_changes(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    outbox = await queue_request.get(Outbox)
    session = await queue_request.get(AsyncSession)

    async with manager.transaction():
        await inbox.add(member_observed, subscription=COMMAND)

    async def reject(event: BaseIntegrationEvent) -> None:
        await outbox.add(member_snapshot)
        raise InboxMessageRejectedException(event_id=event.event_id)

    processor = InboxProcessor(
        inbox,
        manager,
        reject,
        await queue_request.get(InboxCandidateReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=COMMAND,
    )

    assert await processor.process_next() == MessageStatus.FAILED

    async with manager.transaction():
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.FAILED
        )
        assert await session.scalar(select(OutboxMessageModel.id)) is None


async def test_busy_guild_skips_its_next_command_only(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    following = replace(
        member_update(member_observed),
        user_id="23",
    )
    other_guild = replace(
        member_update(following),
        guild_id="99",
    )

    async with manager.transaction():
        for item in (member_observed, following, other_guild):
            await inbox.add(item, subscription=COMMAND)

    async with create_container() as app, app() as request:
        other = await request.get(Inbox)
        other_manager = await request.get(TransactionalManager)

        async with manager.transaction():
            assert await inbox.get_next_pending(subscription=COMMAND) == member_observed

            async with asyncio.timeout(10), other_manager.transaction():
                assert await other.get_next_pending(subscription=COMMAND) == other_guild
                await other.mark_as_processed(
                    other_guild.event_id, subscription=COMMAND
                )
                assert await other.get_next_pending(subscription=COMMAND) is None

            await inbox.mark_as_processed(
                member_observed.event_id, subscription=COMMAND
            )

        async with manager.transaction():
            assert await inbox.get_next_pending(subscription=COMMAND) == following
