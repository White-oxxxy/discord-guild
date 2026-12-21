from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.observe_guild_member.exception import (
    ObservationIdentityConflictException,
)
from src.application.command.member.register_member_evidence.handler import (
    RegisterMemberEvidenceHandler,
)
from src.application.ports.readers.directory_sync.reader import DirectorySyncReader
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import OptimisticLockException
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.directory_sync.base import DirectorySyncObservation
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import Delivery
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.observations.member.factory import MemberCommandFactory
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.event_store import EventSequenceEntryModel, EventSequenceModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.projections.directory import (
    DirectoryDelivery,
    DirectoryPositionProjection,
)
from tests.factories.observations import member_update

EVIDENCE = StreamKey(
    aggregate_type=AggregateType.MEMBER_EVIDENCE,
    guild_id="11",
    entity_id="22",
)


async def test_evidence_stream_replay_and_invalidation(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    handler = await queue_request.get(RegisterMemberEvidenceHandler)
    factory = await queue_request.get(MemberCommandFactory)
    joined_at = member_observed.observed_at - timedelta(days=1)
    command = factory.to_command(replace(member_observed, joined_at=joined_at))

    async with session.begin():
        await handler.handle(command)
        stream = await store.find_stream(EVIDENCE)
        assert stream is not None
        assert await store.has_observation(stream, command.observation_id)
        assert (
            await store.find_stream(
                replace(EVIDENCE, aggregate_type=AggregateType.GUILD_MEMBER)
            )
            is None
        )

    async with session.begin():
        await handler.handle(command)
        await handler.handle(
            factory.to_command(
                replace(member_update(member_observed), joined_at=joined_at)
            )
        )

        with pytest.raises(ObservationIdentityConflictException):
            await handler.handle(replace(command, joined_at=command.observed_at))

        history = await store.load(stream)
        (first,) = history
        assert isinstance(first, MemberJoinTimeObservedDomainEvent)
        assert first.evidence.joined_at == joined_at
        assert first.evidence.observation.observation_id == command.observation_id

        aggregate = MemberEvidenceAggregate.rehydrate(history)
        invalidated = MemberEvidenceInvalidatedDomainEvent(
            aggregate_id=stream,
            key=first.key,
            observation_id=command.observation_id,
            reason="incorrect_source",
        )
        aggregate.observe(invalidated)
        assert (
            await store.save(
                aggregate.pull_events(), expected_version=aggregate.loaded_version
            )
            == []
        )

    async with session.begin():
        await handler.handle(command)
        events = (await store.load_many([stream]))[stream]
        assert events == [first, invalidated]
        assert MemberEvidenceAggregate.rehydrate(events).active == ()

        fresh = replace(
            member_update(member_observed),
            joined_at=joined_at,
            stream_position=command.stream_position + 2,
            source_key="session:44",
        )
        await handler.handle(factory.to_command(fresh))

    async with session.begin():
        restored = MemberEvidenceAggregate.rehydrate(await store.load(stream))
        assert restored.loaded_version == AggregateVersion(3)
        (current,) = restored.active
        assert current.observation.observation_id == fresh.observation_id
        assert restored.pull_events() == []
        assert await session.scalar(select(EventSequenceModel)) is None
        assert await session.scalar(select(EventSequenceEntryModel)) is None
        assert await session.scalar(select(OutboxMessageModel)) is None

    with pytest.raises(OptimisticLockException):
        async with session.begin():
            await store.save(
                [replace(invalidated)], expected_version=AggregateVersion(1)
            )


async def test_duplicate_receipt_after_inbox_cleanup(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    positions = await queue_request.get(DirectoryPositionProjection)
    handler = await queue_request.get(RegisterMemberEvidenceHandler)
    factory = await queue_request.get(MemberCommandFactory)
    store = await queue_request.get(EventStore)
    joined_at = member_observed.observed_at - timedelta(days=1)
    first = replace(member_observed, joined_at=joined_at)
    repeated = replace(member_update(first), joined_at=joined_at)

    async with session.begin():
        for event in (first, repeated):
            await inbox.add(event, subscription=InboxSubscription.COMMAND)
            pending = await inbox.get_next_pending(
                subscription=InboxSubscription.COMMAND
            )
            assert pending is not None
            assert pending.event_id == event.event_id
            await handler.handle(factory.to_command(pending))
            await positions.apply(event)
            await inbox.mark_as_processed(
                event.event_id, subscription=InboxSubscription.COMMAND
            )

        assert await positions.delivery_order(repeated) is DirectoryDelivery.DUPLICATE
        stream = await store.find_stream(EVIDENCE)
        assert stream is not None
        assert await store.get_current_agg_version(stream) == AggregateVersion(1)

        evidence = MemberEvidenceAggregate.rehydrate(await store.load(stream))
        assert evidence.key is not None
        evidence.observe(
            MemberEvidenceInvalidatedDomainEvent(
                aggregate_id=stream,
                key=evidence.key,
                observation_id=first.observation_id,
                reason="incorrect_source",
            )
        )
        await store.save(
            evidence.pull_events(), expected_version=evidence.loaded_version
        )

        await session.execute(
            delete(InboxDeliveryModel).where(
                InboxDeliveryModel.event_id == repeated.event_id
            )
        )
        await session.execute(
            delete(InboxMessageModel).where(
                InboxMessageModel.event_id == repeated.event_id
            )
        )

    async with session.begin():
        assert (
            await positions.delivery_order(replace(repeated, event_id=uuid4()))
            is DirectoryDelivery.DUPLICATE
        )

        changed = replace(repeated, source_key="changed")
        await inbox.add(changed, subscription=InboxSubscription.COMMAND)
        assert await inbox.get_next_pending(subscription=InboxSubscription.COMMAND)

        for conflicting in (
            changed,
            replace(repeated, joined_at=repeated.observed_at),
            replace(repeated, event_id=uuid4(), stream_position=1),
            replace(repeated, observation_id=uuid4(), stream_position=1),
        ):
            with pytest.raises(InboxMessageRejectedException):
                await positions.delivery_order(conflicting)

        await inbox.mark_as_failed(
            changed.event_id, subscription=InboxSubscription.COMMAND
        )
        reader = await queue_request.get(DirectorySyncReader)
        start = DirectorySyncObservation(
            guild_id=GuildDiscordIdValue(first.guild_id),
            sync_id=uuid4(),
            scope="members",
            observation_id=uuid4(),
            stream_position=first.stream_position - 1,
            observed_at=first.observed_at - timedelta(seconds=1),
            delivery=Delivery.IMPORT,
        )
        finish = replace(
            start,
            observation_id=uuid4(),
            stream_position=repeated.stream_position + 1,
            observed_at=repeated.observed_at + timedelta(seconds=1),
        )
        assert await reader.member_count(start, finish) is None
        assert await positions.delivery_order(repeated) is DirectoryDelivery.DUPLICATE
        restored = MemberEvidenceAggregate.rehydrate(await store.load(stream))
        assert restored.active == ()
        assert restored.loaded_version == AggregateVersion(2)

        await session.execute(
            update(DirectoryObservationModel).values(payload_sha256=None)
        )
        assert await positions.delivery_order(first) is DirectoryDelivery.DUPLICATE

        with pytest.raises(InboxMessageRejectedException):
            await positions.delivery_order(changed)
