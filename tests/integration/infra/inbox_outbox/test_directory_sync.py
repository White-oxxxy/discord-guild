import logging
from dataclasses import replace
from typing import Literal
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.directory_sync.check import (
    DirectorySyncCheck,
    DirectorySyncProgress,
)
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.domain.aggregates.directory_sync.base import GuildDirectorySyncAggregate
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxPageReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildDirectorySyncObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import finish_sync, member_update, role_update
from tests.factories.quarantine_record import kafka_record
from tests.fixtures.inbox_outbox import process_after_rollback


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


async def _progress(
    request: AsyncContainer,
    event: GuildDirectorySyncObservedIntegrationEvent,
) -> DirectorySyncProgress:
    manager = await request.get(TransactionalManager)
    store = await request.get(EventStore)
    check = await request.get(DirectorySyncCheck)
    key = StreamKey(
        aggregate_type=AggregateType.GUILD_DIRECTORY_SYNC,
        guild_id=event.guild_id,
        entity_id=str(event.sync_id),
    )

    async with manager.transaction():
        stream_id = await store.find_stream(key)
        assert stream_id is not None
        history = await store.load(stream_id)
        run = GuildDirectorySyncAggregate.rehydrate(history)

        assert len(history) <= 2
        assert run.pull_events() == []

        return await check.evaluate(run)


@pytest.mark.parametrize("scope", ["members", "roles"])
async def test_sync_waits_for_the_last_relevant_barrier(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    scope: Literal["members", "roles"],
) -> None:
    manager = await queue_request.get(TransactionalManager)
    positions = await queue_request.get(DirectoryPositionReader)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    start = replace(directory_sync, scope=scope, stream_position=1)
    finish = replace(finish_sync(start), stream_position=2)
    matched = DirectorySyncProgress(
        status="matched",
        expected_count=0,
        processed_count=0,
        member_count=0 if scope == "members" else None,
    )
    incomplete = DirectorySyncProgress(
        status="incomplete", expected_count=0, processed_count=0
    )

    await _deliver(queue_request, start)
    await _deliver(queue_request, finish)

    async with manager.transaction():
        other = ProcessingBarrier(scope=BarrierScope.GUILD, guild_id="99")
        await quarantine.register(
            kafka_record(), error_code="schema", barriers=(other,)
        )

    assert await _progress(queue_request, start) == matched

    async with manager.transaction():
        pending = ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True)

        roles = replace(
            coverage_changed,
            aggregate_id=str(uuid4()),
            event_id=uuid4(),
            activity_family="roles",
        )

        for offset, event in enumerate((coverage_changed, roles), start=1):
            entry = await quarantine.register(
                replace(kafka_record(), offset=offset),
                error_code="schema",
                barriers=(pending,),
            )
            await inbox.add(event, subscription=InboxSubscription.COMMAND)
            await quarantine.admit(entry, event=event)

        assert (
            await positions.applied_position(start.guild_id) == finish.stream_position
        )

    assert await _progress(queue_request, start) == incomplete
    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await _progress(queue_request, start) == incomplete
    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await _progress(queue_request, start) == matched


async def test_empty_sync_and_conflicting_boundaries(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    session = await queue_request.get(AsyncSession)
    start = directory_sync
    finish = finish_sync(start)

    await _deliver(queue_request, start)
    assert (await _progress(queue_request, start)).status == "running"

    await _deliver(queue_request, replace(start, event_id=uuid4()))
    await _deliver(
        queue_request,
        replace(finish, scope="members", event_id=uuid4()),
        MessageStatus.FAILED,
    )
    await _deliver(
        queue_request,
        replace(finish, stream_position=start.stream_position, event_id=uuid4()),
        MessageStatus.FAILED,
    )
    await _deliver(queue_request, finish)
    await _deliver(queue_request, replace(finish, event_id=uuid4()))
    await _deliver(
        queue_request,
        replace(finish, item_count=1, event_id=uuid4()),
        MessageStatus.FAILED,
    )
    await _deliver(
        queue_request,
        finish_sync(start, failure_code="forbidden"),
        MessageStatus.FAILED,
    )

    assert await _progress(queue_request, start) == DirectorySyncProgress(
        status="matched",
        expected_count=0,
        processed_count=0,
    )

    async with manager.transaction():
        assert await session.scalar(select(OutboxMessageModel)) is None


async def test_late_unchanged_role_counts_once_and_excess_is_conflict(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    start = directory_sync
    role = replace(role_observed, stream_position=start.stream_position - 1)
    snapshot = replace(
        role_update(role),
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=start.sync_id,
        stream_position=start.stream_position + 1,
    )

    await _deliver(queue_request, role)
    await _deliver(queue_request, finish_sync(start, item_count=1))
    assert (await _progress(queue_request, start)).status == "waiting_for_start"

    await _deliver(queue_request, start)
    assert await _progress(queue_request, start) == DirectorySyncProgress(
        status="incomplete",
        expected_count=1,
        processed_count=0,
    )

    await _deliver(queue_request, snapshot)
    await _deliver(queue_request, replace(snapshot, event_id=uuid4()))
    assert await _progress(queue_request, start) == DirectorySyncProgress(
        status="matched",
        expected_count=1,
        processed_count=1,
    )

    other = replace(
        role_update(snapshot),
        role_id="99",
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=start.sync_id,
    )
    await _deliver(queue_request, other)

    assert await _progress(queue_request, start) == DirectorySyncProgress(
        status="conflict",
        expected_count=1,
        processed_count=2,
    )


async def test_member_count_ignores_other_runs_and_rejected_snapshots(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    start = replace(directory_sync, scope="members")
    snapshot = replace(
        member_observed,
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=start.sync_id,
        stream_position=start.stream_position + 1,
    )
    await _deliver(queue_request, start)
    await _deliver(
        queue_request,
        replace(snapshot, event_id=uuid4(), user_id="0"),
        MessageStatus.FAILED,
    )
    other_id = uuid4()
    await _deliver(
        queue_request,
        replace(
            snapshot,
            event_id=uuid4(),
            observation_id=other_id,
            aggregate_id=str(other_id),
            stream_position=start.stream_position + 2,
            sync_id=uuid4(),
            user_id="99",
        ),
    )
    await _deliver(queue_request, snapshot)
    await _deliver(queue_request, finish_sync(start, item_count=1))

    assert await _progress(queue_request, start) == DirectorySyncProgress(
        status="matched",
        expected_count=1,
        processed_count=1,
    )


async def test_failed_sync_keeps_known_roles_and_rejects_completion(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    start = directory_sync
    failure = finish_sync(start, failure_code="missing_access")

    await _deliver(
        queue_request, replace(role_observed, stream_position=start.stream_position - 1)
    )
    await _deliver(queue_request, start)
    await _deliver(queue_request, failure)
    await _deliver(queue_request, finish_sync(start), MessageStatus.FAILED)

    assert await _progress(queue_request, start) == DirectorySyncProgress(
        status="failed",
        failure_code="missing_access",
    )

    async with manager.transaction():
        role_id = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_ROLE,
                guild_id=start.guild_id,
                entity_id=role_observed.role_id,
            )
        )
        assert role_id is not None
        assert len(await store.load(role_id)) == 1


async def test_snapshot_outside_the_run_cannot_confirm_zero(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    start = directory_sync
    snapshot = replace(
        role_observed,
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=start.sync_id,
        stream_position=start.stream_position - 1,
    )

    await _deliver(queue_request, start)
    await _deliver(queue_request, snapshot)
    await _deliver(queue_request, finish_sync(start))

    assert await _progress(queue_request, start) == DirectorySyncProgress(
        status="conflict",
        expected_count=0,
        processed_count=0,
    )


async def test_two_items_at_one_position_are_not_a_match(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    start = directory_sync
    first = replace(
        role_observed,
        action="snapshot",
        source="reconciliation",
        delivery="import",
        source_key=f"{start.sync_id}:33",
        sync_id=start.sync_id,
        stream_position=start.stream_position + 1,
    )
    second = replace(
        role_update(first),
        action="snapshot",
        source="reconciliation",
        delivery="import",
        source_key=f"{start.sync_id}:44",
        sync_id=start.sync_id,
        role_id="44",
        stream_position=first.stream_position,
    )

    await _deliver(queue_request, start)
    await _deliver(queue_request, first)
    await _deliver(queue_request, second, MessageStatus.FAILED)
    await _deliver(queue_request, finish_sync(start, item_count=2))

    assert await _progress(queue_request, start) == DirectorySyncProgress(
        status="incomplete",
        expected_count=2,
        processed_count=1,
    )

    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)

    async with manager.transaction():
        assert (
            await store.find_stream(
                StreamKey(
                    aggregate_type=AggregateType.GUILD_ROLE,
                    guild_id=start.guild_id,
                    entity_id=second.role_id,
                )
            )
            is None
        )


async def test_retry_after_rollback_of_completion(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    handler = await queue_request.get(DirectoryObservationHandler)
    session = await queue_request.get(AsyncSession)
    reader = await queue_request.get(DirectoryPositionReader)
    directory_sync = replace(directory_sync, stream_position=1)
    finish = replace(finish_sync(directory_sync), stream_position=2)

    await _deliver(queue_request, directory_sync)

    async with manager.transaction():
        await inbox.add(finish, subscription=InboxSubscription.COMMAND)

    async def fail(event: BaseIntegrationEvent) -> None:
        await handler.handle(event)
        raise RuntimeError("interrupted")

    processor = InboxProcessor(
        inbox,
        manager,
        fail,
        await queue_request.get(InboxPageReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=InboxSubscription.COMMAND,
    )

    with pytest.raises(RuntimeError, match="interrupted"):
        await processor.process_next()

    assert (await _progress(queue_request, directory_sync)).status == "running"

    async with manager.transaction():
        status = await session.scalar(
            select(InboxDeliveryModel.status).where(
                InboxDeliveryModel.event_id == finish.event_id
            )
        )
        assert status == MessageStatus.PENDING
        assert await reader.applied_position(directory_sync.guild_id) == 1

    retry = await queue_request.get(InboxProcessor)
    assert await process_after_rollback(retry) == MessageStatus.PROCESSED
    assert (await _progress(queue_request, directory_sync)).status == "matched"

    async with manager.transaction():
        assert await reader.applied_position(directory_sync.guild_id) == 2


async def test_late_snapshot_triggers_recheck_with_live_changes(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    member_observed: GuildMemberObservedIntegrationEvent,
    caplog: pytest.LogCaptureFixture,
) -> None:
    start = replace(directory_sync, scope="members", stream_position=1)
    first = replace(
        member_observed,
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=start.sync_id,
        stream_position=2,
    )
    left = replace(member_update(first), action="remove")
    joined = replace(member_update(left), action="add", user_id="55")
    late = replace(
        member_update(joined),
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=start.sync_id,
        user_id="66",
    )
    returned = replace(member_update(late), action="add", user_id=first.user_id)
    finish = replace(finish_sync(start, item_count=2), stream_position=7)

    with caplog.at_level(logging.INFO, logger=DirectorySyncCheck.__module__):
        for event in (start, first, left, joined, returned, finish):
            await _deliver(queue_request, event)

        assert (await _progress(queue_request, start)).status == "incomplete"
        assert "Directory sync rechecked" not in caplog.messages

        await _deliver(queue_request, late)
        await _deliver(queue_request, replace(late, event_id=uuid4()))

    (record,) = (r for r in caplog.records if r.message == "Directory sync rechecked")
    assert record.__dict__["sync_id"] == str(start.sync_id)
    assert record.__dict__["member_count"] == 3
    assert record.__dict__["processed_count"] == 2

    await _deliver(
        queue_request,
        replace(member_update(returned), action="remove", stream_position=8),
    )
    assert (await _progress(queue_request, start)).member_count == 3


async def test_matching_snapshots_wait_for_live_departure(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    start = replace(directory_sync, scope="members", stream_position=1)
    snapshot = replace(
        member_observed,
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=start.sync_id,
        stream_position=2,
    )
    finish = replace(finish_sync(start, item_count=1), stream_position=4)

    await _deliver(queue_request, start)
    await _deliver(queue_request, snapshot)
    await _deliver(queue_request, finish)

    progress = await _progress(queue_request, start)
    assert progress.status == "matched"
    assert progress.member_count is None

    await _deliver(queue_request, replace(member_update(snapshot), action="remove"))

    assert (await _progress(queue_request, start)).member_count == 0


async def test_one_gap_rechecks_all_crossed_completions_in_order(
    queue_request: AsyncContainer,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    caplog: pytest.LogCaptureFixture,
) -> None:
    first = replace(directory_sync, stream_position=1)
    first_end = replace(finish_sync(first), stream_position=2)
    sync_id = uuid4()
    observation_id = uuid4()
    second = replace(
        first,
        aggregate_id=str(observation_id),
        observation_id=observation_id,
        event_id=uuid4(),
        source_key=f"{sync_id}:started",
        sync_id=sync_id,
        scope="members",
        stream_position=3,
    )
    second_end = replace(finish_sync(second), stream_position=4)

    with caplog.at_level(logging.INFO, logger=DirectorySyncCheck.__module__):
        for event in (second_end, second, first_end, first):
            await _deliver(queue_request, event)

    results = [
        (r.__dict__["sync_id"], r.__dict__["member_count"])
        for r in caplog.records
        if r.message == "Directory sync rechecked"
    ]
    assert results == [(str(first.sync_id), None), (str(second.sync_id), 0)]
