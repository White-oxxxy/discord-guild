from dataclasses import replace
from unittest.mock import patch
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_audit.base import GuildMemberAuditAggregate
from src.domain.event.member import (
    GuildMemberLeftDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxPageReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    ObservedMemberRoles,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.member_audit import MemberAuditEvidenceModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.projections.member_audit import MemberAuditProjection
from tests.factories.observations import member_update
from tests.fixtures.inbox_outbox import process_after_rollback

MEMBER = StreamKey(
    aggregate_type=AggregateType.GUILD_MEMBER,
    guild_id="11",
    entity_id="22",
)
AUDIT = StreamKey(
    aggregate_type=AggregateType.GUILD_MEMBER_AUDIT,
    guild_id="11",
    entity_id="55",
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


@pytest.mark.parametrize("audit_first", [True, False])
async def test_match_role_changes_in_either_order(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
    audit_first: bool,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    update = replace(
        member_update(member_observed), roles=ObservedMemberRoles(role_ids=("33", "66"))
    )

    if audit_first:
        await _deliver(queue_request, member_audit)

        async with manager.transaction():
            assert await store.find_stream(MEMBER) is None
            pending = (await session.scalars(select(MemberAuditEvidenceModel))).one()
            assert pending.membership_id is None
            assert pending.fact_ids == []
            assert await session.scalar(select(OutboxMessageModel)) is None

    await _deliver(queue_request, member_observed)
    await _deliver(queue_request, update)

    if not audit_first:
        await _deliver(queue_request, member_audit)

    async with manager.transaction():
        member_id = await store.find_stream(MEMBER)
        assert member_id is not None
        history = await store.load(member_id)
        changes = [
            event
            for event in history
            if isinstance(
                event, (MemberRoleAssignedDomainEvent, MemberRoleRemovedDomainEvent)
            )
        ]
        evidence = (await session.scalars(select(MemberAuditEvidenceModel))).one()

        assert len(changes) == 2
        assert all(event.occurred_at is None for event in changes)
        assert evidence.membership_id == changes[0].membership_id
        assert evidence.fact_ids == [str(event.id) for event in changes]

    reverted = replace(member_update(update), roles=member_observed.roles)
    await _deliver(queue_request, reverted)
    await _deliver(queue_request, replace(member_update(reverted), roles=update.roles))

    async with manager.transaction():
        assert await session.scalar(select(MemberAuditEvidenceModel.fact_ids)) == []
        assert (
            await session.scalar(select(MemberAuditEvidenceModel.membership_id)) is None
        )


async def test_late_kick_identifies_closed_membership_without_closing_rejoin(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    departure = replace(member_update(member_observed), action="remove")
    rejoin = replace(
        member_update(departure), action="add", roles=member_observed.roles
    )
    kick = replace(member_audit, action="kick", added_role_ids=(), removed_role_ids=())

    for event in (member_observed, departure, rejoin, kick):
        await _deliver(queue_request, event)

    async with manager.transaction():
        member_id = await store.find_stream(MEMBER)
        assert member_id is not None
        history = await store.load(member_id)
        member = GuildMemberAggregate.rehydrate(history)
        (left,) = [
            event for event in history if isinstance(event, GuildMemberLeftDomainEvent)
        ]
        evidence = (await session.scalars(select(MemberAuditEvidenceModel))).one()

        assert evidence.membership_id == left.membership_id
        assert evidence.fact_ids == [str(left.id)]
        assert left.occurred_at is None
        assert member.membership_id is not None
        assert member.membership_id != left.membership_id
        assert member.last_observation is not None
        assert member.last_observation.observation_id == rejoin.observation_id


async def test_duplicate_and_conflicting_audit_entries(
    queue_request: AsyncContainer,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    first = replace(member_audit, delivery="live", added_role_ids=("66", "77"))
    observation_id = uuid4()
    repeat = replace(
        member_audit,
        event_id=uuid4(),
        aggregate_id=str(observation_id),
        observation_id=observation_id,
        added_role_ids=("77", "66"),
        stream_position=first.stream_position + 1,
    )
    await _deliver(queue_request, first)
    await _deliver(queue_request, repeat)
    await _deliver(
        queue_request,
        replace(first, event_id=uuid4(), user_id="99"),
        MessageStatus.FAILED,
    )
    await _deliver(
        queue_request,
        replace(repeat, event_id=uuid4(), removed_role_ids=()),
        MessageStatus.FAILED,
    )

    async with manager.transaction():
        audit_id = await store.find_stream(AUDIT)
        assert audit_id is not None
        history = await store.load(audit_id)
        audit = GuildMemberAuditAggregate.rehydrate(history)

        assert len(history) == 1
        assert audit.pull_events() == []
        assert audit.evidence is not None
        assert audit.evidence.observation.observation_id == first.observation_id
        assert audit.evidence.observation.delivery == "live"
        assert audit.evidence.entry.audit_created_at == first.audit_created_at
        assert audit.evidence.entry.added_role_ids == first.added_role_ids


async def test_rollback_audit_and_retry(
    queue_request: AsyncContainer,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    handler = await queue_request.get(DirectoryObservationHandler)

    async with manager.transaction():
        await inbox.add(member_audit, subscription=InboxSubscription.COMMAND)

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

    async with manager.transaction():
        assert await store.find_stream(AUDIT) is None
        assert await session.scalar(select(MemberAuditEvidenceModel)) is None
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PENDING
        )

    retry = await queue_request.get(InboxProcessor)

    assert await process_after_rollback(retry) == MessageStatus.PROCESSED

    async with manager.transaction():
        stream_id = await store.find_stream(AUDIT)
        assert stream_id is not None
        assert await store.has_observation(stream_id, member_audit.observation_id)
        assert len(await store.load(stream_id)) == 1
        assert await session.scalar(select(MemberAuditEvidenceModel)) is not None


async def test_failure_during_audit_linking_leaves_inbox_pending(
    queue_request: AsyncContainer,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)

    async with manager.transaction():
        await inbox.add(member_audit, subscription=InboxSubscription.COMMAND)

    with (
        patch.object(
            MemberAuditProjection,
            "apply",
            side_effect=RuntimeError("projection failed"),
        ) as apply,
        pytest.raises(RuntimeError, match="projection failed"),
    ):
        await processor.process_next()

    apply.assert_awaited_once()

    async with manager.transaction():
        assert await store.find_stream(AUDIT) is None
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PENDING
        )

    assert await process_after_rollback(processor) == MessageStatus.PROCESSED
