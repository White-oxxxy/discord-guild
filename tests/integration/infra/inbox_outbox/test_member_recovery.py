from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.member import MemberJoinRecoveredDomainEvent
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    ObservedMemberRoles,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import member_update
from tests.fixtures.inbox_outbox import process_after_rollback


async def _deliver(
    request: AsyncContainer,
    event: GuildMemberObservedIntegrationEvent,
    expected: MessageStatus = MessageStatus.PROCESSED,
) -> None:
    manager = await request.get(TransactionalManager)
    inbox = await request.get(Inbox)
    processor = await request.get(InboxProcessor)

    async with manager.transaction():
        await inbox.add(event, subscription=InboxSubscription.COMMAND)

    assert await processor.process_next() == expected


@pytest.mark.parametrize("closed", [False, True])
async def test_reconcile_add_before_discovery(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    closed: bool,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    journal = await queue_request.get(MemberHistoryReader)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    first = replace(
        member_observed,
        stream_position=1,
        joined_at=member_observed.observed_at - timedelta(seconds=1),
    )
    discovery = replace(
        member_update(first),
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=uuid4(),
        roles=first.roles,
        member_profile=first.member_profile,
        discord_profile=first.discord_profile,
    )
    await _deliver(queue_request, discovery)

    if closed:
        await _deliver(
            queue_request, replace(member_update(discovery), action="remove")
        )

    async with manager.transaction():
        stream = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
            )
        )
        assert stream is not None
        before = await store.load(stream)
        current = GuildMemberAggregate.rehydrate(before)
        position = await journal.latest_position("11")
        publications = set(await session.scalars(select(OutboxMessageModel.event_id)))

    await _deliver(
        queue_request,
        replace(first, event_id=uuid4(), roles=ObservedMemberRoles(role_ids=())),
        MessageStatus.FAILED,
    )
    await _deliver(queue_request, first)
    await _deliver(queue_request, replace(first, event_id=uuid4()))

    async with manager.transaction():
        assert await reader.applied_position("11") == (3 if closed else 2)
        history = await store.load(stream)
        assert history[:-1] == before
        recovered = history[-1]
        assert isinstance(recovered, MemberJoinRecoveredDomainEvent)
        assert recovered.fact_id == recovered.membership_id == history[0].id
        assert recovered.observation.observation_id == first.observation_id

        restored = GuildMemberAggregate.rehydrate(history)
        assert restored.joined_at == (None if closed else first.joined_at)
        assert restored.last_observation == current.last_observation
        assert restored.membership_id == current.membership_id
        assert restored.roles == current.roles
        assert restored.profile == current.profile
        assert restored.pull_events() == []

        assert await journal.latest_position("11") == position + 1
        (revision,) = await journal.read_page(
            "11", after=position, through=position + 1, limit=1
        )
        assert revision.revision == 2
        assert revision.action == "joined"
        assert revision.fact_id == history[0].id
        assert revision.occurred_at == first.joined_at
        assert revision.supporting_observation_ids == (first.observation_id,)
        assert set(
            await session.scalars(select(OutboxMessageModel.event_id))
        ) == publications | {revision.event_id}


async def test_retry_rollback_and_unresolved_gap_stop(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    handler = await queue_request.get(DirectoryObservationHandler)
    session = await queue_request.get(AsyncSession)
    first = replace(member_observed, stream_position=1)
    left = replace(member_update(first), action="remove")
    other = replace(first, user_id="99")

    await _deliver(queue_request, left, MessageStatus.FAILED)
    async with manager.transaction():
        await inbox.add(other, subscription=InboxSubscription.COMMAND)

    async def fail(event: BaseIntegrationEvent) -> None:
        await handler.handle(event)
        raise RuntimeError("interrupted")

    interrupted = InboxProcessor(
        inbox,
        manager,
        fail,
        await queue_request.get(InboxCandidateReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=InboxSubscription.COMMAND,
    )
    with pytest.raises(RuntimeError, match="interrupted"):
        await interrupted.process_next()

    query = select(InboxDeliveryModel.status, InboxDeliveryModel.retry_key).where(
        InboxDeliveryModel.event_id == left.event_id
    )
    async with manager.transaction():
        assert (
            await session.scalar(
                select(InboxDeliveryModel.status).where(
                    InboxDeliveryModel.event_id == other.event_id
                )
            )
            == MessageStatus.PENDING
        )
        assert (await session.execute(query)).one() == (
            MessageStatus.FAILED,
            "member:11:2",
        )

    assert await process_after_rollback(processor) == MessageStatus.PROCESSED
    assert await processor.process_next() == MessageStatus.FAILED
    assert await processor.process_next() is None

    async with manager.transaction():
        assert (await session.execute(query)).one() == (MessageStatus.FAILED, None)


async def test_conflicting_waiters_do_not_pick_a_winner(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    processor = await queue_request.get(InboxProcessor)
    reader = await queue_request.get(DirectoryPositionReader)
    first = replace(member_observed, stream_position=1)
    left = replace(member_update(first), action="remove")
    other = replace(member_update(first), user_id="99", action="remove")

    await _deliver(queue_request, left, MessageStatus.FAILED)
    await _deliver(queue_request, other, MessageStatus.FAILED)
    await _deliver(queue_request, first)

    assert await processor.process_next() is None

    async with manager.transaction():
        assert await reader.applied_position("11") == 1


async def test_reconciliation_does_not_infer_membership_across_a_gap(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    journal = await queue_request.get(MemberHistoryReader)
    first = replace(
        member_observed,
        stream_position=1,
        joined_at=member_observed.observed_at,
    )
    discovery = replace(
        member_update(first),
        stream_position=3,
        action="snapshot",
        source="reconciliation",
        delivery="import",
        sync_id=uuid4(),
        roles=first.roles,
        member_profile=first.member_profile,
        discord_profile=first.discord_profile,
    )
    await _deliver(queue_request, discovery)
    await _deliver(queue_request, first, MessageStatus.FAILED)
    await _deliver(
        queue_request,
        replace(member_update(first), action="add"),
        MessageStatus.FAILED,
    )

    async with manager.transaction():
        assert await reader.applied_position("11") == 0
        assert await journal.latest_position("11") == 3
