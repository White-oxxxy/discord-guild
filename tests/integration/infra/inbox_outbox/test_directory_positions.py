from dataclasses import replace
from uuid import uuid4

from dishka import AsyncContainer
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.coverage.check import HistoryCoverageCheck
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.transactional_manager import TransactionalManager
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildDirectorySyncObservedIntegrationEvent,
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import role_update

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
    await _deliver(queue_request, third, MessageStatus.FAILED)
    await _deliver(queue_request, second)

    async with manager.transaction():
        assert not await inbox.requeue_failed(first.event_id, subscription=subscription)
        assert await inbox.requeue_failed(third.event_id, subscription=subscription)
        assert not await inbox.requeue_failed(third.event_id, subscription=subscription)

    assert await processor.process_next() == MessageStatus.PROCESSED

    async with manager.transaction():
        stream_id = await store.find_stream(KEY)
        assert stream_id is not None
        assert await store.has_observation(stream_id, third.event_id)
        coverage = GuildHistoryCoverageAggregate.rehydrate(await store.load(stream_id))
        assert coverage.checkpoint is not None
        assert coverage.checkpoint.collector_version == 3
        assert await reader.applied_position("11") == 0
