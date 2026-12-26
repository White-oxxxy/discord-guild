import asyncio
from dataclasses import replace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, update
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy.ext.asyncio import AsyncEngine

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.domain.event_store.base import AggregateType
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import (
    BarrierPageReader,
    Quarantine,
)
from src.infra.adapters.inbox_outbox.processors.barriers import BarrierReconciler
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierReleaseOutcome,
    BarrierScope,
    GuildBarrierCandidate,
    ProcessingBarrier,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildDirectorySyncObservedIntegrationEvent,
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.observations import finish_sync, member_update, role_update
from tests.factories.quarantine_record import admit_observation

COMMAND = InboxSubscription.COMMAND


@pytest.mark.parametrize("evidence_first", [False, True])
@pytest.mark.parametrize("both_completed", [False, True])
async def test_late_admission_waits_for_both_subscriptions_and_unblocks_the_next_position(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    evidence_first: bool,
    both_completed: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    positions = await queue_request.get(DirectoryPositionReader)
    reconciler = await queue_request.get(BarrierReconciler)
    event = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    pending = ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)

    first, second = (evidence, commands) if evidence_first else (commands, evidence)
    assert await first.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        original = await session.scalar(
            select(InboxDeliveryModel.id).where(
                InboxDeliveryModel.subscription == COMMAND
            )
        )
        assert original is not None
        receipt = (await session.scalars(select(DirectoryObservationModel))).one()
        assert receipt.command_delivery_id == (None if evidence_first else original)

    if both_completed:
        assert await second.process_next() is MessageStatus.PROCESSED

    history = select(DomainEventModel.event_id).order_by(DomainEventModel.event_id)
    messages = select(OutboxMessageModel.id).order_by(OutboxMessageModel.id)
    deliveries = select(InboxDeliveryModel.id).order_by(InboxDeliveryModel.id)

    async with session.begin():
        entry = await admit_observation(quarantine, event, barriers=(pending,))
        await inbox.add(member_update(event), subscription=COMMAND)
        barrier = (await session.scalars(select(InboxProcessingBarrierModel))).one()
        assert barrier.scope is BarrierScope.GUILD
        assert barrier.command_delivery_id is None

    if not both_completed:
        await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())

        async with session.begin():
            assert (
                await session.scalar(select(InboxProcessingBarrierModel.id)) is not None
            )
            assert await positions.confirmed_position(event.guild_id) is None

        assert await second.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert (
            await session.scalar(select(DirectoryObservationModel.command_delivery_id))
            == original
        )
        assert await positions.confirmed_position(event.guild_id) is None
        before_history = (await session.scalars(history)).all()
        before_messages = (await session.scalars(messages)).all()
        before_deliveries = (await session.scalars(deliveries)).all()

    assert await commands.process_next() is None

    await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())

    async with session.begin():
        assert await positions.confirmed_position(event.guild_id) == 1
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert await quarantine.get(entry.id) == entry
        assert (await session.scalars(history)).all() == before_history
        assert (await session.scalars(messages)).all() == before_messages
        assert (await session.scalars(deliveries)).all() == before_deliveries

    assert await commands.process_next() is MessageStatus.PROCESSED


@pytest.mark.parametrize("kind", ["member", "role", "audit", "sync"])
async def test_legacy_receipt_requires_a_matching_fact_in_the_original_stream(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    kind: str,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reconciler = await queue_request.get(BarrierReconciler)
    events = {
        "member": member_observed,
        "role": role_observed,
        "audit": member_audit,
        "sync": directory_sync,
    }
    event = replace(events[kind], stream_position=1)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        await session.execute(
            update(DirectoryObservationModel).values(command_delivery_id=None)
        )
        await admit_observation(quarantine, event)

    await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        receipt = (await session.scalars(select(DirectoryObservationModel))).one()
        assert receipt.command_delivery_id is None
        assert receipt.event_id == event.event_id


@pytest.mark.parametrize("failure_code", [None, "missing_access"])
async def test_legacy_reconciliation_uses_the_observed_version_of_each_stream(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
    directory_sync: GuildDirectorySyncObservedIntegrationEvent,
    failure_code: str | None,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reconciler = await queue_request.get(BarrierReconciler)
    positions = await queue_request.get(DirectoryPositionReader)
    created = replace(role_observed, stream_position=1)
    changed = replace(role_update(created), name="Staff")
    deleted = replace(role_update(changed), action="delete", name=None, position=None)
    start = replace(directory_sync, stream_position=4)
    finish = replace(finish_sync(start, failure_code=failure_code), stream_position=5)
    events = (created, changed, deleted, start, finish)

    for event in events:
        async with session.begin():
            await inbox.add(event, subscription=COMMAND)

        assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        await session.execute(
            update(DirectoryObservationModel).values(command_delivery_id=None)
        )

        for offset, event in enumerate(events):
            await admit_observation(quarantine, event, offset=offset)

    await reconciler.process_page(cursor=None, size=5, stop=asyncio.Event())

    async with session.begin():
        assert await positions.confirmed_position(start.guild_id) == 5
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None


@pytest.mark.parametrize("legacy", [False, True])
async def test_unchanged_snapshot_without_a_fact_needs_a_direct_delivery_id(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    role_observed: GuildRoleObservedIntegrationEvent,
    legacy: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    positions = await queue_request.get(DirectoryPositionReader)
    reconciler = await queue_request.get(BarrierReconciler)
    first = replace(role_observed, stream_position=1)
    snapshot = replace(
        role_update(first),
        source="reconciliation",
        action="snapshot",
        delivery="import",
        sync_id=uuid4(),
    )

    for event in (first, snapshot):
        async with session.begin():
            await inbox.add(event, subscription=COMMAND)

        assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        fact = select(DomainEventModel.event_id).where(
            DomainEventModel.observation_id == snapshot.observation_id
        )
        assert await session.scalar(fact) is None

        if legacy:
            await session.execute(
                update(DirectoryObservationModel)
                .where(DirectoryObservationModel.event_id == snapshot.event_id)
                .values(command_delivery_id=None)
            )

        await admit_observation(quarantine, snapshot)
        assert await positions.applied_position(first.guild_id) == 2
        assert await positions.confirmed_position(first.guild_id) is None

    trace = Mock()
    sqlalchemy_event.listen(
        migration_engine.sync_engine, "before_cursor_execute", trace
    )

    try:
        await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())
    finally:
        sqlalchemy_event.remove(
            migration_engine.sync_engine, "before_cursor_execute", trace
        )

    history_reads = [
        call.args[2] for call in trace.call_args_list if "domain_events" in call.args[2]
    ]
    assert len(history_reads) == (1 if legacy else 0)

    async with session.begin():
        assert await positions.confirmed_position(first.guild_id) == (
            None if legacy else 2
        )
        assert await session.scalar(fact) is None


async def test_command_changed_since_page_read_keeps_the_legacy_barrier(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reader = await queue_request.get(BarrierPageReader)
    event = replace(role_observed, stream_position=1)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        await session.execute(
            update(DirectoryObservationModel).values(command_delivery_id=None)
        )
        await admit_observation(quarantine, event)

    page = await reader.read_page(cursor=None, size=1)
    (candidate,) = page.candidates
    assert isinstance(candidate, GuildBarrierCandidate)

    async with session.begin():
        await session.execute(update(InboxDeliveryModel).values(id=uuid4()))
        outcome = await quarantine.release_applied(
            candidate.decision,
            guild_id=candidate.guild_id,
            expected_command_id=candidate.command_id,
        )
        assert outcome is BarrierReleaseOutcome.UNCONFIRMED
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is not None


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("new_event_id", [False, True])
async def test_replay_does_not_replace_the_original_receipt(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
    legacy: bool,
    new_event_id: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reconciler = await queue_request.get(BarrierReconciler)
    event = replace(role_observed, stream_position=1)
    replay = replace(event, event_id=uuid4()) if new_event_id else event

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        original = (await session.scalars(select(InboxDeliveryModel.id))).one()

        if legacy:
            await session.execute(
                update(DirectoryObservationModel).values(command_delivery_id=None)
            )

        if not new_event_id:
            await session.execute(delete(InboxDeliveryModel))

        await inbox.add(replay, subscription=COMMAND)
        entry = await admit_observation(quarantine, replay)

    assert await commands.process_next() is MessageStatus.PROCESSED
    await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())

    async with session.begin():
        assert (
            await quarantine.release_applied(entry, guild_id=event.guild_id)
            is BarrierReleaseOutcome.UNCONFIRMED
        )
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is not None
        receipt = (await session.scalars(select(DirectoryObservationModel))).one()
        assert receipt.command_delivery_id == (None if legacy else original)
        assert receipt.event_id == event.event_id


@pytest.mark.parametrize(
    "change",
    [
        "stream",
        "version",
        "schema",
        "time",
        "digest",
        "observation",
        "envelope",
        "no_processed_at",
        "delivery",
    ],
)
async def test_mismatched_confirmation_does_not_release_the_barrier(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
    change: str,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reconciler = await queue_request.get(BarrierReconciler)
    event = replace(role_observed, stream_position=1)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        receipt = DirectoryObservationModel
        await session.execute(update(receipt).values(command_delivery_id=None))
        await admit_observation(quarantine, event)

        match change:
            case "stream":
                await session.execute(
                    update(AggregateStreamModel).values(stream_key="other")
                )

            case "version":
                await session.execute(
                    update(AggregateStreamModel).values(current_version=0)
                )

            case "schema":
                await session.execute(
                    update(DomainEventModel).values(schema_version=999)
                )

            case "time":
                await session.execute(
                    update(DomainEventModel).values(recorded_at=event.observed_at)
                )

            case "digest":
                await session.execute(update(receipt).values(payload_sha256=None))

            case "observation":
                await session.execute(
                    update(DomainEventModel).values(observation_id=uuid4())
                )

            case "envelope":
                await session.execute(
                    update(InboxMessageModel).values(aggregate_id=str(uuid4()))
                )

            case "no_processed_at":
                await session.execute(
                    update(InboxDeliveryModel).values(processed_at=None)
                )

            case "delivery":
                await session.execute(
                    update(receipt).values(command_delivery_id=uuid4())
                )

    await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is not None


@pytest.mark.parametrize("change", ["profile_only", "conflicting_times"])
async def test_profile_or_conflicting_facts_cannot_confirm_a_member_command(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    change: str,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reconciler = await queue_request.get(BarrierReconciler)
    event = replace(member_observed, stream_position=1)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        await session.execute(
            update(DirectoryObservationModel).values(command_delivery_id=None)
        )
        await admit_observation(quarantine, event)

        history = DomainEventModel
        stream = AggregateStreamModel
        keys = await session.execute(select(stream.aggregate_type, stream.aggregate_id))
        streams = {kind: identity for kind, identity in keys}

        assert AggregateType.DISCORD_PROFILE in streams

        primary = streams[AggregateType.GUILD_MEMBER]
        facts = await session.scalars(
            select(history.event_id)
            .where(history.aggregate_id == primary)
            .order_by(history.aggregate_version)
        )
        identities = facts.all()

        assert len(identities) > 1

        if change == "profile_only":
            await session.execute(
                update(history)
                .where(history.aggregate_id == primary)
                .values(observation_id=None)
            )

        else:
            await session.execute(
                update(history)
                .where(history.event_id == identities[-1])
                .values(recorded_at=event.observed_at)
            )

    await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is not None
