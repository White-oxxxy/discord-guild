import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.command.member.confirm_member_presence.handler import (
    ConfirmMemberPresenceHandler,
)
from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.register_member_evidence.handler import (
    RegisterMemberEvidenceHandler,
)
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.readers.directory_sync.reader import DirectorySyncReader
from src.bootstrap.ioc.container import create_container
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.directory_sync.base import DirectorySyncObservation
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import Delivery
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.event_store import EventSequenceEntryModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.observations import member_update
from tests.fixtures.inbox_outbox import process_after_rollback
from tests.ioc.database import engine_provider

COMMAND = InboxSubscription.COMMAND
EVIDENCE = InboxSubscription.EVIDENCE
KEY = StreamKey(
    aggregate_type=AggregateType.MEMBER_EVIDENCE, guild_id="11", entity_id="22"
)


@pytest.mark.parametrize("evidence_first", [False, True])
async def test_independent_delivery_order_and_retry(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    evidence_first: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    store = await queue_request.get(EventStore)
    event = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )

    with pytest.raises(RuntimeError, match="abort"):
        async with session.begin():
            await inbox.add(event, subscription=COMMAND)
            raise RuntimeError("abort")

    async with session.begin():
        assert await session.scalar(select(InboxMessageModel)) is None
        assert await session.scalar(select(InboxDeliveryModel)) is None
        await inbox.add(event, subscription=COMMAND)
        assert (
            await session.scalars(select(InboxMessageModel.event_id))
        ).one() == event.event_id
        assert set(await session.scalars(select(InboxDeliveryModel.subscription))) == {
            COMMAND,
            EVIDENCE,
        }

    if not evidence_first:
        assert await commands.process_next() == MessageStatus.PROCESSED

    register = await queue_request.get(RegisterMemberEvidenceHandler)
    original = register.handle

    async def interrupt(command: ObserveGuildMemberCommand) -> None:
        await original(command)
        assert await store.find_stream(KEY) is not None
        raise RuntimeError("interrupted")

    with (
        patch.object(RegisterMemberEvidenceHandler, "handle", side_effect=interrupt),
        pytest.raises(RuntimeError, match="interrupted"),
    ):
        await evidence.process_next()

    async with session.begin():
        assert await store.find_stream(KEY) is None
        assert await session.scalar(
            select(DirectoryObservationModel.command_applied)
        ) is (None if evidence_first else True)
        assert (
            await session.scalar(
                select(InboxDeliveryModel.status).where(
                    InboxDeliveryModel.subscription == EVIDENCE
                )
            )
            == MessageStatus.PENDING
        )

    assert await process_after_rollback(evidence) == MessageStatus.PROCESSED
    assert await evidence.process_next() is None

    if evidence_first:
        async with session.begin():
            assert (
                await session.scalar(select(DirectoryObservationModel.command_applied))
                is False
            )
            assert await session.scalar(select(EventSequenceEntryModel)) is None
            assert await session.scalar(select(OutboxMessageModel)) is None

        assert await commands.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        stream = await store.find_stream(KEY)
        assert stream is not None
        aggregate = MemberEvidenceAggregate.rehydrate(await store.load(stream))
        (join,) = aggregate.active
        assert join.observation.observation_id == event.observation_id
        assert join.joined_at == event.joined_at
        assert await session.scalar(
            select(DirectoryObservationModel.evidence_delivery_id)
        ) == await session.scalar(
            select(InboxDeliveryModel.id).where(
                InboxDeliveryModel.subscription == EVIDENCE
            )
        )


@pytest.mark.parametrize("repeat", [False, True])
async def test_missing_exit_does_not_block_join_evidence(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    repeat: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    store = await queue_request.get(EventStore)
    first = replace(member_observed, stream_position=1, roles=None)
    left = replace(member_update(first), action="remove")
    returned = replace(
        member_update(left),
        action="add",
        joined_at=left.observed_at + timedelta(seconds=1),
    )

    following = replace(member_update(returned), joined_at=returned.joined_at)

    if repeat:
        async with session.begin():
            await inbox.add(following, subscription=COMMAND)

        assert await evidence.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        await inbox.add(first, subscription=COMMAND)
        await inbox.add(returned, subscription=COMMAND)

    assert await commands.process_next() == MessageStatus.PROCESSED
    assert await commands.process_next() == MessageStatus.FAILED
    assert await evidence.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        stream = await store.find_stream(KEY)
        assert stream is not None
        before = await store.load(stream)
        assert len(before) == 1
        assert (
            await session.scalar(
                select(InboxDeliveryModel.retry_key).where(
                    InboxDeliveryModel.event_id == returned.event_id,
                    InboxDeliveryModel.subscription == COMMAND,
                )
            )
            == "member:11:3"
        )
        assert (
            await session.scalars(
                select(DirectoryObservationModel.stream_position).where(
                    DirectoryObservationModel.command_applied
                )
            )
        ).all() == [1]
        await inbox.add(left, subscription=COMMAND)

    assert await commands.process_next() == MessageStatus.PROCESSED

    reader = await queue_request.get(DirectoryPositionReader)
    async with session.begin():
        assert await reader.applied_position("11") == 2

    assert await commands.process_next() == MessageStatus.PROCESSED
    assert await evidence.process_next() is None

    async with session.begin():
        assert await reader.applied_position("11") == 3
        events = await store.load(stream)

        if repeat:
            assert len(events) == 2
            confirmation = events[1]
            assert isinstance(confirmation, MemberPresenceConfirmedDomainEvent)
            assert confirmation.original_observation_id == following.observation_id
            assert (
                confirmation.evidence.observation.observation_id
                == returned.observation_id
            )
            member = await store.find_stream(
                replace(KEY, aggregate_type=AggregateType.GUILD_MEMBER)
            )
            assert member is not None
            assert confirmation.membership_id == (await store.load(member))[-1].id
        else:
            assert events == before

    if repeat:
        assert await commands.process_next() == MessageStatus.PROCESSED

        async with session.begin():
            assert await reader.applied_position("11") == 4
            assert await store.load(stream) == events


async def test_evidence_after_cleanup_respects_invalidation(
    queue_request: AsyncContainer, member_observed: GuildMemberObservedIntegrationEvent
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    store = await queue_request.get(EventStore)
    first = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    repeated = replace(member_update(first), joined_at=first.joined_at)

    for event in (first, repeated):
        async with session.begin():
            await inbox.add(event, subscription=COMMAND)

        assert await commands.process_next() == MessageStatus.PROCESSED
        assert await evidence.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        stream = await store.find_stream(KEY)
        assert stream is not None
        aggregate = MemberEvidenceAggregate.rehydrate(await store.load(stream))
        assert aggregate.loaded_version == AggregateVersion(1)
        assert aggregate.key is not None
        aggregate.observe(
            MemberEvidenceInvalidatedDomainEvent(
                aggregate_id=stream,
                key=aggregate.key,
                observation_id=first.observation_id,
                reason="incorrect_source",
            )
        )
        await store.save(
            aggregate.pull_events(), expected_version=aggregate.loaded_version
        )
        await session.execute(delete(InboxDeliveryModel))
        await session.execute(delete(InboxMessageModel))

    async with session.begin():
        await inbox.add(repeated, subscription=COMMAND)

    assert await evidence.process_next() == MessageStatus.PROCESSED
    assert await commands.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        await inbox.add(
            replace(repeated, event_id=uuid4(), source_key="changed"),
            subscription=COMMAND,
        )

    assert await evidence.process_next() == MessageStatus.FAILED
    assert await commands.process_next() == MessageStatus.FAILED

    async with session.begin():
        assert MemberEvidenceAggregate.rehydrate(await store.load(stream)).active == ()


async def test_invalid_time_rejects_both_deliveries(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    store = await queue_request.get(EventStore)

    invalid = replace(
        member_observed,
        joined_at=member_observed.observed_at + timedelta(seconds=1),
    )
    async with session.begin():
        await inbox.add(invalid, subscription=COMMAND)

    assert await evidence.process_next() == MessageStatus.FAILED
    assert await commands.process_next() == MessageStatus.FAILED

    async with session.begin():
        assert await store.find_stream(KEY) is None
        assert await session.scalar(select(DirectoryObservationModel)) is None
        assert await session.scalar(select(OutboxMessageModel)) is None


async def test_early_evidence_rejects_conflicting_deliveries(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(DirectoryPositionReader)
    first = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    collision = replace(
        member_update(first),
        stream_position=1,
        joined_at=first.observed_at - timedelta(days=1),
    )
    changed = replace(first, event_id=uuid4(), stream_position=2, user_id="99")
    altered = replace(first, event_id=uuid4(), source_key="changed")
    repeated = replace(first, event_id=uuid4())

    for event, expected in (
        (first, MessageStatus.PROCESSED),
        (collision, MessageStatus.FAILED),
        (changed, MessageStatus.FAILED),
        (altered, MessageStatus.FAILED),
        (repeated, MessageStatus.PROCESSED),
    ):
        async with session.begin():
            await inbox.add(event, subscription=COMMAND)

        assert await evidence.process_next() == expected

    async with session.begin():
        assert await reader.latest_member_position("11", "22") == 0
        assert await reader.applied_position("11") == 0
        assert not await reader.clear_member_interval("11", "99", after=0, before=2)
        assert await store.find_stream(replace(KEY, entity_id="99")) is None
        stream = await store.find_stream(KEY)
        assert stream is not None
        (join,) = MemberEvidenceAggregate.rehydrate(await store.load(stream)).active
        assert join.joined_at == first.joined_at

    for _ in range(5):
        assert await commands.process_next() is not None

    async with session.begin():
        deliveries = await session.execute(
            select(InboxDeliveryModel.event_id, InboxDeliveryModel.status).where(
                InboxDeliveryModel.subscription == COMMAND
            )
        )
        assert {event_id: status for event_id, status in deliveries} == {
            first.event_id: MessageStatus.PROCESSED,
            repeated.event_id: MessageStatus.PROCESSED,
            collision.event_id: MessageStatus.FAILED,
            changed.event_id: MessageStatus.FAILED,
            altered.event_id: MessageStatus.FAILED,
        }
        assert await reader.applied_position("11") == 1
        assert await reader.latest_member_position("11", "22") == 1
        assert (
            await session.scalars(select(DirectoryObservationModel.event_id))
        ).all() == [first.event_id]


async def test_concurrent_subscriptions_share_one_receipt(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    store = await queue_request.get(EventStore)
    event = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        evidence = await request.get(EvidenceInboxProcessor)
        results = await asyncio.gather(commands.process_next(), evidence.process_next())

    assert results == [MessageStatus.PROCESSED, MessageStatus.PROCESSED]

    async with session.begin():
        receipt = (await session.scalars(select(DirectoryObservationModel))).one()
        assert receipt.command_applied
        assert receipt.event_id == event.event_id
        stream = await store.find_stream(KEY)
        assert stream is not None
        assert len(await store.load(stream)) == 1


async def test_snapshot_counts_only_after_command(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    reader = await queue_request.get(DirectorySyncReader)
    start = DirectorySyncObservation(
        guild_id=GuildDiscordIdValue("11"),
        sync_id=uuid4(),
        scope="members",
        observation_id=uuid4(),
        stream_position=1,
        observed_at=member_observed.observed_at - timedelta(seconds=1),
        delivery=Delivery.IMPORT,
    )
    finish = replace(
        start,
        observation_id=uuid4(),
        stream_position=3,
        observed_at=member_observed.observed_at + timedelta(seconds=1),
    )
    snapshot = replace(
        member_observed,
        stream_position=2,
        action="snapshot",
        delivery="import",
        source="reconciliation",
        sync_id=start.sync_id,
        joined_at=member_observed.observed_at,
    )

    async with session.begin():
        await inbox.add(snapshot, subscription=COMMAND)

    assert await evidence.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        assert await reader.member_count(start, finish) == 0
        assert (await reader.items(start, finish)).processed_count == 0

    assert await commands.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        assert await reader.member_count(start, finish) == 1
        assert (await reader.items(start, finish)).processed_count == 1


@pytest.mark.parametrize("evidence_first", [False, True])
async def test_second_delivery_confirms_repeated_join_atomically(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    evidence_first: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    store = await queue_request.get(EventStore)
    confirm = await queue_request.get(ConfirmMemberPresenceHandler)
    opening = replace(member_observed, stream_position=1, roles=None)
    original = replace(
        member_update(opening), joined_at=opening.observed_at - timedelta(days=1)
    )
    repeated = replace(
        member_update(original),
        roles=member_observed.roles,
        joined_at=original.joined_at,
    )

    for event in (opening, original):
        async with session.begin():
            await inbox.add(event, subscription=COMMAND)

        assert await commands.process_next() == MessageStatus.PROCESSED

    assert await evidence.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        stream = await store.find_stream(KEY)
        member = await store.find_stream(
            replace(KEY, aggregate_type=AggregateType.GUILD_MEMBER)
        )
        assert stream is not None
        assert member is not None
        membership_id = (await store.load(member))[0].id
        (first,) = await store.load(stream)
        assert isinstance(first, MemberJoinTimeObservedDomainEvent)
        await inbox.add(repeated, subscription=COMMAND)

    early, late = (evidence, commands) if evidence_first else (commands, evidence)
    assert await early.process_next() == MessageStatus.PROCESSED

    handle = confirm.handle

    async def fail_after_save(command: ObserveGuildMemberCommand) -> None:
        await handle(command)
        assert await store.has_observation(stream, command.observation_id)
        raise RuntimeError("interrupt confirmation")

    with (
        patch.object(
            ConfirmMemberPresenceHandler, "handle", side_effect=fail_after_save
        ),
        pytest.raises(RuntimeError, match="interrupt confirmation"),
    ):
        await late.process_next()

    async with session.begin():
        assert await store.load(stream) == [first]
        assert (
            await store.has_observation(member, repeated.observation_id)
            is not evidence_first
        )

        status = await session.scalar(
            select(InboxDeliveryModel.status)
            .where(
                InboxDeliveryModel.event_id == repeated.event_id,
                InboxDeliveryModel.subscription == late.subscription,
            )
            .with_for_update()
        )
        assert status == MessageStatus.PENDING

    assert await process_after_rollback(late) == MessageStatus.PROCESSED

    async with session.begin():
        events = await store.load(stream)
        assert len(events) == 2
        confirmation = events[1]
        assert isinstance(confirmation, MemberPresenceConfirmedDomainEvent)
        assert confirmation.original_observation_id == original.observation_id
        assert confirmation.membership_id == membership_id
        assert (
            confirmation.evidence.observation.observation_id == repeated.observation_id
        )
        restored = MemberEvidenceAggregate.rehydrate(events)
        assert restored.confirmed == {
            (original.observation_id, membership_id): confirmation.evidence
        }
        assert restored.pull_events() == []
        assert (
            await session.scalar(
                select(EventSequenceEntryModel).where(
                    EventSequenceEntryModel.domain_event_id == confirmation.id
                )
            )
            is None
        )
        await inbox.add(replace(repeated, event_id=uuid4()), subscription=COMMAND)

    assert await commands.process_next() == MessageStatus.PROCESSED
    assert await evidence.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        assert await store.load(stream) == events
