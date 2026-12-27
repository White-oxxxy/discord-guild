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
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.member import GuildMemberLeftDomainEvent
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.values.member.base import Source
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.review import (
    RejectedCommandReview,
    ReviewDecision,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    ObservedMemberRoles,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMembershipEndedIntegrationEvent,
)
from src.infra.db.convertors.outbox import OutboxMessageModelConvertor
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import member_update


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


async def test_nonadjacent_add_requires_all_intervening_positions(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    reader = await queue_request.get(DirectoryPositionReader)
    journal = await queue_request.get(MemberHistoryReader)
    first = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    other = replace(member_update(first), user_id="99", action="add")
    discovery = replace(
        member_update(other),
        user_id=first.user_id,
        roles=first.roles,
        discord_profile=first.discord_profile,
        member_profile=first.member_profile,
    )

    await _deliver(queue_request, discovery)
    await _deliver(queue_request, first, MessageStatus.FAILED)
    review = await queue_request.get(RejectedCommandReview)
    (blocked,) = await review.preview("11")
    assert blocked.decision == ReviewDecision.UNRESOLVED

    await _deliver(queue_request, other)
    (ready,) = await review.preview("11")
    assert ready.decision == ReviewDecision.READY
    assert await review.preview("11", after=ready.id) == []
    assert await review.preview("12") == []

    async with manager.transaction():
        assert await reader.applied_position("11") == 0
        assert await journal.latest_position("11") == 4

    assert await review.apply("12", first.event_id) is None
    assert await review.apply("11", first.event_id) == ready
    assert await review.apply("11", first.event_id) is None

    session = await queue_request.get(AsyncSession)
    async with manager.transaction():
        status = await session.scalar(
            select(InboxDeliveryModel.status).where(
                InboxDeliveryModel.subscription == InboxSubscription.COMMAND,
                InboxDeliveryModel.event_id == first.event_id,
            )
        )
        assert status == MessageStatus.PENDING

    processor = await queue_request.get(InboxProcessor)
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert await processor.process_next() is None

    async with manager.transaction():
        assert await reader.applied_position("11") == 3
        facts = await journal.read_page("11", after=0, through=5, limit=5)
        assert facts[-1].action == "joined"
        assert facts[-1].revision == 2
        assert facts[-1].fact_id == facts[0].fact_id
        assert facts[-1].supporting_observation_ids == (first.observation_id,)


@pytest.mark.parametrize(
    "case", ["confirmed", "other_user", "two_kicks", "late_audit", "gap"]
)
async def test_recover_departure_requires_unique_kick_and_rejoin(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
    case: str,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    journal = await queue_request.get(MemberHistoryReader)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    outgoing = await queue_request.get(OutboxEventMapper)
    convertor = await queue_request.get(DirectoryEventConvertor)

    first = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    audit_at = first.observed_at + timedelta(seconds=2)
    kick = replace(
        member_audit,
        action="kick",
        added_role_ids=(),
        removed_role_ids=(),
        user_id="99" if case == "other_user" else first.user_id,
        stream_position=2,
        observed_at=audit_at,
        accurate_at=audit_at,
    )
    returned_at = first.observed_at + timedelta(seconds=5)
    returned = replace(
        member_update(first),
        action="add",
        stream_position=4 if case in ("two_kicks", "gap") else 3,
        joined_at=audit_at if case == "late_audit" else returned_at,
        observed_at=returned_at,
        accurate_at=returned_at,
        roles=ObservedMemberRoles(role_ids=("55",)),
    )
    await _deliver(queue_request, first)
    await _deliver(queue_request, kick)

    if case == "two_kicks":
        observation_id = uuid4()
        await _deliver(
            queue_request,
            replace(
                kick,
                event_id=uuid4(),
                observation_id=observation_id,
                aggregate_id=str(observation_id),
                stream_position=3,
                audit_entry_id="56",
                source_key="11:56",
            ),
        )

    success = case == "confirmed"
    await _deliver(
        queue_request,
        returned,
        MessageStatus.PROCESSED if success else MessageStatus.FAILED,
    )
    if success:
        await _deliver(queue_request, replace(returned, event_id=uuid4()))

    async with manager.transaction():
        stream = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
            )
        )
        assert stream is not None
        history = await store.load(stream)
        restored = GuildMemberAggregate.rehydrate(history)
        assert restored.pull_events() == []
        ended = (
            await session.scalars(
                select(OutboxMessageModel).where(
                    OutboxMessageModel.event_type == "guild.membership.ended"
                )
            )
        ).all()

        if not success:
            assert restored.membership_id == history[0].id
            assert await journal.latest_position("11") == 3
            assert not ended
            return

        assert restored.membership_id != history[0].id
        assert restored.joined_at == returned_at
        assert restored.roles is not None
        assert {role.value for role in restored.roles.ids} == {"55"}

        assert len(ended) == 1
        departure = outgoing.to_event(OutboxMessageModelConvertor.from_orm(ended[0]))
        assert isinstance(departure, GuildMembershipEndedIntegrationEvent)
        assert departure.end_reason == "audit"
        assert departure.sync_id is None
        assert departure.left_at is None
        assert departure.end_observed_at == kick.observed_at != kick.audit_created_at
        assert departure.membership_id == history[0].id != restored.membership_id

        left = next(
            event for event in history if isinstance(event, GuildMemberLeftDomainEvent)
        )
        assert convertor.from_departure(left) == departure

        assert await journal.latest_position("11") == 8
        facts = await journal.read_page("11", after=3, through=8, limit=5)
        assert [fact.action for fact in facts] == [
            "membership_ended",
            "membership_ended",
            "left",
            "joined",
            "initial",
        ]
        assert facts[2].fact_id == departure.event_id == left.id
        assert facts[2].event_id != departure.event_id

        for fact in facts[:3]:
            assert fact.membership_id == history[0].id
            assert fact.source == Source.AUDIT
            assert fact.observation_id == kick.observation_id
            assert fact.occurred_at is None
            assert fact.last_confirmed_at == first.observed_at
            assert fact.first_conflicting_at == audit_at
        assert facts[3].membership_id == restored.membership_id


async def test_old_rejection_can_wait_for_missing_predecessor(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    processor = await queue_request.get(InboxProcessor)
    session = await queue_request.get(AsyncSession)
    review = await queue_request.get(RejectedCommandReview)
    first = replace(member_observed, stream_position=1)
    left = replace(member_update(first), action="remove")
    await _deliver(queue_request, left, MessageStatus.FAILED)

    async with manager.transaction():
        row = await session.scalar(
            select(InboxDeliveryModel).where(
                InboxDeliveryModel.event_id == left.event_id
            )
        )
        assert row is not None
        row.retry_key = None

    (waiting,) = await review.preview("11")
    assert waiting.decision == ReviewDecision.WAITING
    assert await review.apply("11", left.event_id) == waiting
    assert await review.preview("11") == []
    assert await processor.process_next() is None

    await _deliver(queue_request, first)
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert await processor.process_next() is None


async def test_old_rejections_for_same_position_stay_ambiguous(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    review = await queue_request.get(RejectedCommandReview)
    processor = await queue_request.get(InboxProcessor)
    first = replace(member_observed, stream_position=1)
    second = replace(
        member_update(first), action="add", stream_position=1, user_id="99"
    )

    async with manager.transaction():
        for event in (first, second):
            await inbox.add(event, subscription=InboxSubscription.COMMAND)
            assert (
                await inbox.get_next_pending(subscription=InboxSubscription.COMMAND)
                is not None
            )
            await inbox.mark_as_failed(
                event.event_id, subscription=InboxSubscription.COMMAND
            )

    decisions = await review.preview("11")
    assert len(decisions) == 2

    for result in decisions:
        assert result.decision == ReviewDecision.AMBIGUOUS
        assert await review.apply("11", result.event_id) == result

    assert await processor.process_next() is None
