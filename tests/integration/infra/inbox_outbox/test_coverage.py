from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select

from src.application.command.coverage.check import HistoryCoverageCheck
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.transactional_manager import TransactionalManager
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.aggregates.coverage.exception import InvalidHistoryRangeException
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.policies.coverage import HistoryCoveragePolicy
from src.domain.values.coverage.base import GapStatus
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import kafka_record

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


async def test_coverage_replay_and_confirmation(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    outbox = await queue_request.get(Outbox)
    gap = coverage_changed.gap
    assert gap is not None
    end = gap.opened_at + timedelta(hours=1)

    await _deliver(queue_request, coverage_changed)
    await _deliver(queue_request, replace(coverage_changed, event_id=uuid4()))

    progress = replace(
        coverage_changed,
        event_id=uuid4(),
        aggregate_version=2,
        stream_position=4,
        checked_through_at=end,
        gap=None,
    )
    await _deliver(queue_request, progress)

    async with manager.transaction():
        aggregate_id = await store.find_stream(KEY)
        assert aggregate_id is not None
        assert await store.has_observation(aggregate_id, coverage_changed.event_id)
        history = await store.load(aggregate_id)
        assert len(history) == 2

        coverage = GuildHistoryCoverageAggregate.rehydrate(history)
        assert coverage.gaps[gap.gap_id].status is GapStatus.OPEN
        assert not HistoryCoveragePolicy.covers(
            coverage, start_at=gap.opened_at, end_at=end, applied_position=4
        )

    restored = replace(
        progress,
        event_id=uuid4(),
        aggregate_version=3,
        gap=replace(gap, status="restored", resumed_at=end, remaining=()),
    )
    await _deliver(queue_request, restored)

    async with manager.transaction():
        coverage = GuildHistoryCoverageAggregate.rehydrate(
            await store.load(aggregate_id)
        )

        assert coverage.current_version.value == 3
        assert coverage.checkpoint is not None
        assert coverage.checkpoint.collector_version == 3
        assert coverage.gaps[gap.gap_id].status is GapStatus.RESTORED
        assert not coverage.pull_events()
        assert await outbox.get_next_pending() is None

    for position in (None, 3, 4):
        assert HistoryCoveragePolicy.covers(
            coverage, start_at=gap.opened_at, end_at=end, applied_position=position
        ) is (position == 4)


async def test_missing_version_and_regression_leave_stream_unchanged(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    first = replace(coverage_changed, stream_position=2)
    await _deliver(queue_request, first)

    for version, position in [(3, 4), (2, 1), (1, 3)]:
        invalid = replace(
            first, event_id=uuid4(), aggregate_version=version, stream_position=position
        )
        await _deliver(queue_request, invalid, MessageStatus.FAILED)

    async with manager.transaction():
        aggregate_id = await store.find_stream(KEY)
        assert aggregate_id is not None
        assert len(await store.load(aggregate_id)) == 1

    await _deliver(queue_request, replace(first, event_id=uuid4(), aggregate_version=2))

    async with manager.transaction():
        assert len(await store.load(aggregate_id)) == 2


async def test_inbox_routes_members_and_independent_coverage_streams(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)

    await _deliver(queue_request, member_observed)
    await _deliver(queue_request, coverage_changed)
    await _deliver(
        queue_request,
        replace(
            coverage_changed,
            aggregate_id=str(uuid4()),
            event_id=uuid4(),
            activity_family="roles",
        ),
    )

    async with manager.transaction():
        membership = await store.find_stream(KEY)
        roles = await store.find_stream(replace(KEY, entity_id="roles"))
        assert membership is not None and roles is not None
        assert membership != roles
        assert len(await store.load(membership)) == len(await store.load(roles)) == 1


async def test_missing_first_version_rolls_back_stream_creation(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)

    await _deliver(
        queue_request,
        replace(coverage_changed, aggregate_version=2),
        MessageStatus.FAILED,
    )

    async with manager.transaction():
        assert await store.find_stream(KEY) is None

    await _deliver(queue_request, replace(coverage_changed, event_id=uuid4()))

    async with manager.transaction():
        assert await store.find_stream(KEY) is not None


@pytest.mark.parametrize(
    ("barrier", "restricted"),
    [
        (ProcessingBarrier(scope=BarrierScope.GUILD, guild_id="11"), True),
        (
            ProcessingBarrier(
                scope=BarrierScope.GUILD, guild_id="11", first_blocked_position=1
            ),
            True,
        ),
        (ProcessingBarrier(scope=BarrierScope.GUILD, guild_id="99"), False),
        (ProcessingBarrier(scope=BarrierScope.PARTITION), True),
        (ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True), True),
        (ProcessingBarrier(scope=BarrierScope.STREAM), True),
    ],
)
async def test_zero_checkpoint_respects_active_barriers_without_a_next_position(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    barrier: ProcessingBarrier,
    restricted: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    store = await queue_request.get(EventStore)
    quarantine = await queue_request.get(Quarantine)
    positions = await queue_request.get(DirectoryPositionReader)
    check = await queue_request.get(HistoryCoverageCheck)
    checkpoint = replace(coverage_changed, gap=None)
    start = checkpoint.tracking_started_at
    end = checkpoint.checked_through_at

    await _deliver(queue_request, checkpoint)

    async with session.begin():
        identity = await store.find_stream(KEY)
        assert identity is not None
        coverage = GuildHistoryCoverageAggregate.rehydrate(await store.load(identity))
        assert await check.covers(coverage, start_at=start, end_at=end)

        await quarantine.register(
            kafka_record(), error_code="schema", barriers=(barrier,)
        )

    async with session.begin():
        assert await positions.applied_position(checkpoint.guild_id) == 0
        assert (
            await check.covers(coverage, start_at=start, end_at=end) is not restricted
        )

        with pytest.raises(InvalidHistoryRangeException):
            await check.covers(coverage, start_at=start, end_at=start)


@pytest.mark.parametrize("version", [1, 2])
async def test_only_applied_coverage_releases_its_own_unresolved_barrier(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    version: int,
) -> None:
    session = await queue_request.get(WriteSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    quarantine = await queue_request.get(Quarantine)
    pending = ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True)
    explicit = ProcessingBarrier(scope=BarrierScope.PARTITION)
    event = replace(coverage_changed, aggregate_version=version)
    active = select(InboxProcessingBarrierModel.quarantine_id)

    async with session.begin():
        entry = await quarantine.register(
            kafka_record(), error_code="schema", barriers=(pending,)
        )
        other = await quarantine.register(
            replace(kafka_record(), offset=1), error_code="schema", barriers=(pending,)
        )
        hold = await quarantine.register(
            replace(kafka_record(), offset=2), error_code="hold", barriers=(explicit,)
        )
        await inbox.add(event, subscription=InboxSubscription.COMMAND)
        await quarantine.admit(entry, event=event)
        await quarantine.admit(hold, event=event)
        await quarantine.release_coverage(event)
        assert set(await session.scalars(active)) == {entry.id, other.id, hold.id}

    if version == 2:
        assert await processor.process_next() is MessageStatus.FAILED

        async with session.begin():
            assert set(await session.scalars(active)) == {entry.id, other.id, hold.id}

        await _deliver(queue_request, replace(coverage_changed, event_id=uuid4()))

    assert await processor.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert set(await session.scalars(active)) == {other.id, hold.id}


async def test_coverage_release_rolls_back_with_the_domain_event(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)
    handler = await queue_request.get(DirectoryObservationHandler)
    store = await queue_request.get(EventStore)
    pending = ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True)
    active = select(InboxProcessingBarrierModel.quarantine_id)

    async with session.begin():
        entry = await quarantine.register(
            kafka_record(), error_code="schema", barriers=(pending,)
        )
        await inbox.add(coverage_changed, subscription=InboxSubscription.COMMAND)
        await quarantine.admit(entry, event=coverage_changed)

    async with session.begin() as transaction:
        event = await inbox.get_next_pending(subscription=InboxSubscription.COMMAND)
        assert event == coverage_changed

        await quarantine.release_coverage(replace(coverage_changed, stream_position=9))
        assert await session.scalar(active) == entry.id

        await handler.handle(coverage_changed)
        assert await store.find_stream(KEY) is not None
        assert await session.scalar(active) is None

        await transaction.rollback()

    async with session.begin():
        assert await store.find_stream(KEY) is None
        assert await session.scalar(active) == entry.id

    processor = await queue_request.get(InboxProcessor)
    assert await processor.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert await store.find_stream(KEY) is not None
        assert await session.scalar(active) is None
