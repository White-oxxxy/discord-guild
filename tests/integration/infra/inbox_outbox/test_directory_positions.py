import asyncio
from dataclasses import replace
from datetime import timedelta
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import Select, func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.command.coverage.check import HistoryCoverageCheck
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.event.member import MemberFactTimeConfirmedDomainEvent
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildDirectorySyncObservedIntegrationEvent,
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
    ObservedDiscordProfile,
    ObservedMemberProfile,
    ObservedMemberRoles,
    ObservedProfileText,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildMembershipRecordedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.projections.directory import DirectoryPositionProjection
from tests.factories.observations import member_update, role_update
from tests.fixtures.inbox_outbox import process_after_rollback

KEY = StreamKey(
    aggregate_type=AggregateType.GUILD_HISTORY_COVERAGE,
    guild_id="11",
    entity_id="membership",
)


async def _deliver(
    request: AsyncContainer,
    event: BaseIntegrationEvent,
    expected: MessageStatus = MessageStatus.PROCESSED,
) -> None:
    manager = await request.get(TransactionalManager)
    inbox = await request.get(Inbox)
    processor = await request.get(InboxProcessor)

    async with manager.transaction():
        await inbox.add(event, subscription=InboxSubscription.COMMAND)

    assert await processor.process_next() == expected


async def test_checkpoint_waits_for_the_contiguous_prefix(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(DirectoryPositionReader)
    check = await queue_request.get(HistoryCoverageCheck)
    checkpoint = replace(coverage_changed, stream_position=4, gap=None)

    await _deliver(queue_request, checkpoint)

    async with manager.transaction():
        stream_id = await store.find_stream(KEY)
        assert stream_id is not None
        coverage = GuildHistoryCoverageAggregate.rehydrate(await store.load(stream_id))
        assert await reader.applied_position("11") == 0

    member = replace(member_observed, stream_position=1)
    role = replace(role_observed, stream_position=2)
    audit = replace(member_audit, stream_position=3)
    sync = replace(directory_sync, stream_position=4)

    for event in (sync, member, audit, replace(member, event_id=uuid4())):
        await _deliver(queue_request, event)

    await _deliver(
        queue_request, replace(role, event_id=uuid4(), name=None), MessageStatus.FAILED
    )
    await _deliver(
        queue_request, replace(role, guild_id="99", event_id=uuid4(), stream_position=1)
    )

    async with manager.transaction():
        assert await reader.applied_position("11") == 1
        assert await reader.applied_position("99") == 1
        assert not await check.covers(
            coverage,
            start_at=checkpoint.tracking_started_at,
            end_at=checkpoint.checked_through_at,
        )

    await _deliver(queue_request, role)

    async with manager.transaction():
        assert await reader.applied_position("11") == 4
        assert await reader.applied_position("99") == 1
        assert await check.covers(
            coverage,
            start_at=checkpoint.tracking_started_at,
            end_at=checkpoint.checked_through_at,
        )


async def test_noop_snapshot_guards_the_role_against_late_changes(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    store = await queue_request.get(EventStore)
    first = replace(role_observed, stream_position=1)
    late = replace(role_update(first), name="Stale")
    snapshot = replace(
        role_update(role_update(first)),
        action="snapshot",
        source="reconciliation",
        sync_id=uuid4(),
        delivery="import",
    )
    changed = replace(role_update(snapshot), name="Staff")
    key = StreamKey(
        aggregate_type=AggregateType.GUILD_ROLE,
        guild_id="11",
        entity_id=first.role_id,
    )

    await _deliver(queue_request, first)
    await _deliver(queue_request, snapshot)
    await _deliver(queue_request, late, MessageStatus.FAILED)

    async with manager.transaction():
        role_id = await store.find_stream(key)
        assert role_id is not None
        assert len(await store.load(role_id)) == 1
        assert await reader.applied_position("11") == 1

    await _deliver(queue_request, changed)
    await _deliver(queue_request, replace(snapshot, event_id=uuid4()))
    await _deliver(
        queue_request,
        replace(snapshot, event_id=uuid4(), stream_position=2),
        MessageStatus.FAILED,
    )
    await _deliver(
        queue_request,
        replace(snapshot, event_id=uuid4(), name="Other"),
        MessageStatus.FAILED,
    )

    async with manager.transaction():
        history = await store.load(role_id)
        role = GuildRoleAggregate.rehydrate(history)

        assert len(history) == 2
        assert role.details is not None
        assert role.details.name == "Staff"
        assert await reader.applied_position("11") == 1


async def test_unchanged_snapshot_advances_and_replay_does_not_count_twice(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    session = await queue_request.get(AsyncSession)
    first = replace(role_observed, stream_position=1)
    snapshot = replace(
        role_update(first),
        source="reconciliation",
        action="snapshot",
        delivery="import",
        sync_id=uuid4(),
    )

    await _deliver(queue_request, first)
    await _deliver(queue_request, snapshot)
    await _deliver(queue_request, replace(snapshot, event_id=uuid4()))

    async with manager.transaction():
        assert await reader.applied_position("11") == 2
        assert (
            await session.scalar(
                select(func.count()).select_from(DirectoryObservationModel)
            )
            == 2
        )
        assert (
            await session.scalar(select(func.count()).select_from(OutboxMessageModel))
            == 1
        )


async def test_restore_missing_coverage_version_from_inbox(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(DirectoryPositionReader)
    first = replace(coverage_changed, gap=None)
    second = replace(first, event_id=uuid4(), aggregate_version=2, stream_position=3)
    third = replace(second, event_id=uuid4(), aggregate_version=3, stream_position=5)
    subscription = InboxSubscription.COMMAND

    await _deliver(queue_request, first)
    fourth = replace(third, event_id=uuid4(), aggregate_version=4, stream_position=6)
    await _deliver(queue_request, fourth, MessageStatus.FAILED)
    await _deliver(queue_request, third, MessageStatus.FAILED)
    await _deliver(
        queue_request,
        replace(second, event_id=uuid4(), activity_family="roles", aggregate_version=1),
    )
    assert await processor.process_next() is None

    await _deliver(queue_request, second)

    async with manager.transaction():
        assert not await inbox.requeue_failed(first.event_id, subscription=subscription)
        assert not await inbox.requeue_failed(third.event_id, subscription=subscription)

    assert await processor.process_next() == MessageStatus.PROCESSED
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert await processor.process_next() is None

    async with manager.transaction():
        stream_id = await store.find_stream(KEY)
        assert stream_id is not None
        assert await store.has_observation(stream_id, third.event_id)
        assert await store.has_observation(stream_id, fourth.event_id)
        coverage = GuildHistoryCoverageAggregate.rehydrate(await store.load(stream_id))
        assert coverage.checkpoint is not None
        assert coverage.checkpoint.collector_version == 4
        assert await reader.applied_position("11") == 0


async def test_late_role_snapshot_matches_historical_state_only(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    first = replace(role_observed, stream_position=1)
    late = replace(
        role_update(first),
        source="reconciliation",
        action="snapshot",
        delivery="import",
        sync_id=uuid4(),
    )
    changed = replace(role_update(late), name="Staff")
    conflict = replace(role_update(first), name=changed.name)

    await _deliver(queue_request, first)
    await _deliver(queue_request, changed)
    await _deliver(queue_request, conflict, MessageStatus.FAILED)

    async with manager.transaction():
        assert await reader.applied_position(first.guild_id) == 1

    await _deliver(queue_request, late)
    await _deliver(queue_request, replace(late, event_id=uuid4()))

    async with manager.transaction():
        assert await reader.applied_position(first.guild_id) == 3
        assert await reader.latest_role_position(first.guild_id, first.role_id) == 3

        stream = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_ROLE,
                guild_id=first.guild_id,
                entity_id=first.role_id,
            )
        )
        assert stream is not None
        history = await store.load(stream)
        role = GuildRoleAggregate.rehydrate(history)

        assert len(history) == 2
        assert role.details is not None
        assert role.details.name == changed.name
        assert (
            await session.scalar(select(func.count()).select_from(OutboxMessageModel))
            == 2
        )


async def test_late_update_before_deletion_requires_known_role_state(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    session = await queue_request.get(AsyncSession)
    first = replace(role_observed, stream_position=1)
    late = role_update(first)
    deleted = replace(role_update(late), action="delete", position=None, name=None)

    await _deliver(queue_request, first)
    await _deliver(queue_request, deleted)
    await _deliver(
        queue_request,
        replace(role_update(first), action="delete", position=None, name=None),
        MessageStatus.FAILED,
    )
    await _deliver(queue_request, late)

    async with manager.transaction():
        assert await reader.applied_position(first.guild_id) == 3
        assert (
            await session.scalar(select(func.count()).select_from(OutboxMessageModel))
            == 2
        )

    unknown = replace(role_update(deleted), name="New role", role_id="99", position=1)
    await _deliver(queue_request, role_update(unknown))
    await _deliver(queue_request, unknown, MessageStatus.FAILED)

    async with manager.transaction():
        assert await reader.applied_position(first.guild_id) == 3


async def test_late_member_snapshot_checks_both_profiles_and_roles_at_the_gap(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    first = replace(member_observed, stream_position=1)
    late = replace(
        member_update(first),
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=uuid4(),
        roles=ObservedMemberRoles(role_ids=("44", "33")),
        discord_profile=ObservedDiscordProfile(
            global_name=ObservedProfileText(value=None)
        ),
        member_profile=first.member_profile,
    )
    changed = replace(
        member_update(late),
        roles=ObservedMemberRoles(role_ids=()),
        discord_profile=ObservedDiscordProfile(
            global_name=ObservedProfileText(value="Bob")
        ),
        member_profile=ObservedMemberProfile(nickname=ObservedProfileText(value=None)),
    )

    await _deliver(queue_request, first)
    await _deliver(queue_request, changed)

    async with manager.transaction():
        member = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER,
                guild_id=first.guild_id,
                entity_id=first.user_id,
            )
        )
        profile = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.DISCORD_PROFILE, entity_id=first.user_id
            )
        )
        assert member is not None and profile is not None
        member_history = await store.load(member)
        profile_history = await store.load(profile)

    for conflict in (
        replace(member_update(first), roles=changed.roles),
        replace(member_update(first), discord_profile=changed.discord_profile),
        replace(member_update(first), member_profile=changed.member_profile),
        replace(member_update(first), joined_at=late.observed_at),
        replace(member_update(first), action="add"),
        replace(member_update(first), action="remove"),
    ):
        await _deliver(queue_request, conflict, MessageStatus.FAILED)

    async with manager.transaction():
        assert await reader.applied_position(first.guild_id) == 1

    await _deliver(queue_request, late)
    await _deliver(queue_request, replace(late, event_id=uuid4()))

    async with manager.transaction():
        assert await reader.applied_position(first.guild_id) == 3
        assert await store.load(member) == member_history
        assert await store.load(profile) == profile_history
        assert (
            await session.scalar(select(func.count()).select_from(OutboxMessageModel))
            == 9
        )


async def test_late_member_update_requires_an_active_period_at_its_position(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    first = replace(member_observed, stream_position=1)
    late = member_update(first)
    left = replace(member_update(late), action="remove")
    absent = member_update(left)
    returned = replace(member_update(absent), action="add")

    for event in (first, left, returned):
        await _deliver(queue_request, event)

    await _deliver(queue_request, absent, MessageStatus.FAILED)
    await _deliver(
        queue_request,
        replace(member_update(first), joined_at=late.observed_at),
        MessageStatus.FAILED,
    )
    await _deliver(queue_request, late)

    async with manager.transaction():
        assert await reader.applied_position(first.guild_id) == 3


async def test_late_member_roles_before_role_deletion(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    first = replace(member_observed, stream_position=1)
    late = replace(member_update(first), roles=first.roles)
    deletion = replace(
        role_observed,
        stream_position=3,
        action="delete",
        name=None,
        position=None,
        observed_at=member_update(late).observed_at,
        accurate_at=member_update(late).observed_at,
    )

    await _deliver(queue_request, first)
    await _deliver(queue_request, deletion)
    await _deliver(queue_request, late)

    async with manager.transaction():
        assert await reader.applied_position(first.guild_id) == 3


async def test_late_join_time_preserves_newer_state_and_replays_once(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(DirectoryPositionReader)
    journal = await queue_request.get(MemberHistoryReader)
    outbox = await queue_request.get(Outbox)
    first = replace(member_observed, stream_position=1)
    late = replace(
        member_update(first),
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=uuid4(),
        joined_at=first.observed_at - timedelta(days=1),
        roles=first.roles,
        member_profile=first.member_profile,
        discord_profile=first.discord_profile,
    )
    matching = replace(member_update(late), joined_at=late.joined_at)
    changed = replace(
        member_update(matching),
        roles=ObservedMemberRoles(role_ids=()),
        member_profile=ObservedMemberProfile(nickname=ObservedProfileText(value="Bob")),
        discord_profile=ObservedDiscordProfile(username="bob"),
    )

    await _deliver(queue_request, first)
    await _deliver(queue_request, changed)

    async with manager.transaction():
        stream = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
            )
        )
        profile = await store.find_stream(
            StreamKey(aggregate_type=AggregateType.DISCORD_PROFILE, entity_id="22")
        )
        assert stream is not None and profile is not None
        history = await store.load(stream)
        current = GuildMemberAggregate.rehydrate(history)
        profile_history = await store.load(profile)
        position = await journal.latest_position("11")
        while (pending := await outbox.get_next_pending()) is not None:
            await outbox.mark_as_published(pending.event_id)

    await _deliver(queue_request, late)
    await _deliver(queue_request, replace(late, event_id=uuid4()))
    await _deliver(
        queue_request,
        replace(member_update(late), joined_at=first.observed_at),
        MessageStatus.FAILED,
    )
    await _deliver(queue_request, matching)

    async with manager.transaction():
        assert await reader.applied_position("11") == 4
        assert await store.load(profile) == profile_history
        updated = await store.load(stream)
        assert updated[:-1] == history
        confirmation = updated[-1]
        assert isinstance(confirmation, MemberFactTimeConfirmedDomainEvent)
        assert confirmation.observation.observation_id == late.observation_id

        restored = GuildMemberAggregate.rehydrate(updated)
        assert restored.joined_at == late.joined_at
        assert restored.last_observation == current.last_observation
        assert restored.roles == current.roles
        assert restored.profile == current.profile

        published = await outbox.get_next_pending()
        assert isinstance(published, GuildMembershipRecordedIntegrationEvent)
        assert published.fact_id == history[0].id
        assert published.revision == 2
        assert published.supporting_observation_ids == (late.observation_id,)
        assert published.occurred_at == late.joined_at
        assert published.stream_position == position + 1
        await outbox.mark_as_published(published.event_id)
        assert await outbox.get_next_pending() is None

        assert await journal.latest_position("11") == position + 1
        (revision,) = await journal.read_page(
            "11", after=position, through=position + 1, limit=1
        )
        assert revision.event_id == published.event_id


async def test_late_join_rollback_leaves_position_open_for_retry(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    handler = await queue_request.get(DirectoryObservationHandler)
    reader = await queue_request.get(DirectoryPositionReader)
    journal = await queue_request.get(MemberHistoryReader)
    session = await queue_request.get(AsyncSession)
    first = replace(member_observed, stream_position=1)
    late = replace(member_update(first), joined_at=first.observed_at)
    unchanged = replace(member_update(late), roles=first.roles)

    await _deliver(queue_request, first)
    await _deliver(queue_request, unchanged)

    count = select(func.count()).select_from(OutboxMessageModel)
    async with manager.transaction():
        await inbox.add(late, subscription=InboxSubscription.COMMAND)
        position = await journal.latest_position("11")
        before = await session.scalar(count)
        assert before is not None

    async def fail(event: BaseIntegrationEvent) -> None:
        await handler.handle(event)
        raise RuntimeError("interrupted")

    processor = InboxProcessor(
        inbox,
        manager,
        fail,
        await queue_request.get(InboxCandidateReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=InboxSubscription.COMMAND,
    )
    with pytest.raises(RuntimeError, match="interrupted"):
        await processor.process_next()

    async with manager.transaction():
        assert await reader.applied_position("11") == 1
        assert await journal.latest_position("11") == position
        assert await session.scalar(count) == before
        status = await session.scalar(
            select(InboxDeliveryModel.status).where(
                InboxDeliveryModel.subscription == InboxSubscription.COMMAND,
                InboxDeliveryModel.event_id == late.event_id,
            )
        )
        assert status == MessageStatus.PENDING

    retry = await queue_request.get(InboxProcessor)
    assert await process_after_rollback(retry) == MessageStatus.PROCESSED
    assert await retry.process_next() is None

    async with manager.transaction():
        assert await reader.applied_position("11") == 3
        assert await journal.latest_position("11") == position + 1
        assert await session.scalar(count) == before + 1


@pytest.mark.parametrize("rejoined", [False, True])
async def test_confirm_join_after_departure(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    rejoined: bool,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(DirectoryPositionReader)
    journal = await queue_request.get(MemberHistoryReader)
    outbox = await queue_request.get(Outbox)
    first = replace(member_observed, stream_position=1)
    late = replace(
        member_update(first),
        joined_at=first.observed_at - timedelta(days=1),
        member_profile=first.member_profile,
        roles=first.roles,
    )
    matching = replace(member_update(late), joined_at=late.joined_at)
    left = replace(member_update(matching), action="remove")

    await _deliver(queue_request, first)
    await _deliver(queue_request, left)

    if rejoined:
        returned = replace(
            member_update(left),
            action="add",
            joined_at=left.observed_at + timedelta(seconds=1),
            roles=ObservedMemberRoles(role_ids=("55",)),
            member_profile=ObservedMemberProfile(
                nickname=ObservedProfileText(value="Bob")
            ),
        )
        await _deliver(queue_request, returned)

    async with manager.transaction():
        stream = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
            )
        )
        assert stream is not None
        original = await store.load(stream)
        current = GuildMemberAggregate.rehydrate(original)
        position = await journal.latest_position("11")

        while (pending := await outbox.get_next_pending()) is not None:
            await outbox.mark_as_published(pending.event_id)

    await _deliver(queue_request, late)
    await _deliver(queue_request, replace(late, event_id=uuid4()))
    await _deliver(
        queue_request,
        replace(member_update(late), joined_at=first.observed_at),
        MessageStatus.FAILED,
    )
    await _deliver(queue_request, matching)

    async with manager.transaction():
        assert await reader.applied_position("11") == (5 if rejoined else 4)
        updated = await store.load(stream)
        assert updated[:-1] == original
        correction = updated[-1]
        assert isinstance(correction, MemberFactTimeConfirmedDomainEvent)
        assert correction.membership_id == correction.fact_id == original[0].id
        assert correction.occurred_at == late.joined_at

        restored = GuildMemberAggregate.rehydrate(updated)
        assert restored.membership_id == current.membership_id
        assert restored.joined_at == current.joined_at
        assert restored.last_observation == current.last_observation
        assert restored.roles == current.roles
        assert restored.profile == current.profile
        assert restored.pull_events() == []

        published = await outbox.get_next_pending()
        assert isinstance(published, GuildMembershipRecordedIntegrationEvent)
        assert published.fact_id == published.membership_id == original[0].id
        assert published.action == "joined"
        assert published.revision == 2
        assert published.supporting_observation_ids == (late.observation_id,)
        await outbox.mark_as_published(published.event_id)
        assert await outbox.get_next_pending() is None

        assert await journal.latest_position("11") == position + 1
        (revision,) = await journal.read_page(
            "11", after=position, through=position + 1, limit=1
        )
        assert revision.event_id == published.event_id


async def test_requeue_missing_membership_transitions_preserves_original_facts(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    processor = await queue_request.get(InboxProcessor)
    reader = await queue_request.get(DirectoryPositionReader)
    journal = await queue_request.get(MemberHistoryReader)
    first = replace(
        member_observed,
        stream_position=1,
        joined_at=member_observed.observed_at,
        roles=None,
    )
    left = replace(member_update(first), action="remove")
    returned = replace(
        member_update(left),
        action="add",
        joined_at=left.observed_at + timedelta(seconds=1),
    )

    await _deliver(queue_request, left, MessageStatus.FAILED)
    await _deliver(queue_request, first)

    async with manager.transaction():
        assert await reader.applied_position("11") == 1
        assert await journal.latest_position("11") == 1

    assert await processor.process_next() == MessageStatus.PROCESSED
    await _deliver(queue_request, returned)

    for event in (left, returned):
        await _deliver(queue_request, replace(event, event_id=uuid4()))

    async with manager.transaction():
        assert await reader.applied_position("11") == 3
        assert await journal.latest_position("11") == 3
        facts = await journal.read_page("11", after=0, through=3, limit=3)
        opening, departure, rejoin = facts

        assert [fact.action for fact in facts] == ["joined", "left", "joined"]
        assert len({fact.fact_id for fact in facts}) == 3
        assert opening.membership_id == departure.membership_id != rejoin.membership_id
        assert departure.occurred_at is None
        assert rejoin.occurred_at == returned.joined_at

        for fact, source in zip(facts, (first, left, returned), strict=True):
            assert fact.revision == 1
            assert fact.observation_id == source.observation_id
            assert fact.observed_at == source.observed_at


async def test_missing_exit_retries_only_after_the_gap_closes(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    processor = await queue_request.get(InboxProcessor)
    reader = await queue_request.get(DirectoryPositionReader)
    first = replace(member_observed, stream_position=1, roles=None)
    left = replace(member_update(first), action="remove")
    returned = replace(
        member_update(left),
        action="add",
        joined_at=left.observed_at + timedelta(seconds=1),
    )

    await _deliver(queue_request, first)
    await _deliver(queue_request, returned, MessageStatus.FAILED)
    assert await processor.process_next() is None

    await _deliver(
        queue_request,
        replace(member_update(first), guild_id="12", stream_position=1, action="add"),
    )
    assert await processor.process_next() is None

    await _deliver(queue_request, left)
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert await processor.process_next() is None

    async with manager.transaction():
        assert await reader.applied_position("11") == 3


async def test_progress_creation_race(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    first = replace(role_observed, stream_position=1)
    barrier = asyncio.Barrier(2)

    async def write(event: GuildRoleObservedIntegrationEvent) -> None:
        async with AsyncSession(migration_engine) as session:
            projection = DirectoryPositionProjection(_session=session)
            scalar = session.scalar
            synchronized = False

            async def read(statement: Any) -> Any:
                nonlocal synchronized
                value = await scalar(statement)
                if isinstance(statement, Select) and not synchronized:
                    assert value is None
                    synchronized = True
                    await barrier.wait()
                return value

            async def apply() -> None:
                async with session.begin():
                    await projection.apply(event)

            with patch.object(session, "scalar", new=read):
                await TransactionRetry().run(apply)
            assert synchronized

    async with asyncio.timeout(30), asyncio.TaskGroup() as group:
        group.create_task(write(first))
        group.create_task(write(role_update(first)))

    session = await queue_request.get(AsyncSession)
    async with session.begin():
        assert (
            await session.scalars(select(DirectoryProgressModel.applied_position))
        ).one() == 2
        assert set(
            await session.scalars(select(DirectoryObservationModel.stream_position))
        ) == {1, 2}


async def test_progress_retries_gap_across_page_boundary(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    projection = await queue_request.get(DirectoryPositionProjection)
    reader = await queue_request.get(DirectoryPositionReader)
    first = replace(role_observed, stream_position=1)
    missing = role_update(first)
    guild = first.guild_id

    async with session.begin():
        assert await projection.apply(first) == 1
        session.add_all(
            DirectoryObservationModel(
                guild_id=guild,
                stream_position=position,
                event_id=uuid4(),
                observation_id=uuid4(),
                event_type=first.event_type,
                command_applied=position != 516,
            )
            for position in range(3, 518)
        )

    attempts = 0

    async def fill() -> None:
        nonlocal attempts
        async with session.begin():
            assert await reader.applied_position(guild) == 1
            assert await projection.apply(missing) == 515
            assert await reader.applied_position(guild) == 515
            attempts += 1
            if attempts == 1:
                await session.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )

    await TransactionRetry().run(fill)
    assert attempts == 2

    async with session.begin():
        assert await reader.applied_position(guild) == 515
        entries = select(func.count()).select_from(DirectoryObservationModel)
        assert await session.scalar(entries) == 517
