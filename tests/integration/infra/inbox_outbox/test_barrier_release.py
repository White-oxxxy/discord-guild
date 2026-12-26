import asyncio
from dataclasses import replace
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.adapters.quarantine import (
    SQLAlchemyQuarantineAdapter,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineTransitionException,
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierReleaseOutcome,
    BarrierScope,
    ProcessingBarrier,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.observations import member_update
from tests.factories.quarantine_record import admit_observation, kafka_record

COMMAND = InboxSubscription.COMMAND
EVIDENCE = InboxSubscription.EVIDENCE
RELEASED = BarrierReleaseOutcome.RELEASED
UNCONFIRMED = BarrierReleaseOutcome.UNCONFIRMED
ABSENT = BarrierReleaseOutcome.ABSENT
BOUNDARY = ProcessingBarrier(
    scope=BarrierScope.GUILD, guild_id="11", first_blocked_position=1
)


@pytest.mark.parametrize("evidence_first", [False, True])
async def test_release_waits_for_both_original_deliveries(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    evidence_first: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    event = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    following = member_update(event)

    async with session.begin():
        await inbox.add(following, subscription=COMMAND)
        await inbox.add(event, subscription=COMMAND)
        entry = await admit_observation(quarantine, event)

        assert await quarantine.release_applied(entry, guild_id="11") is UNCONFIRMED

    first, second = (evidence, commands) if evidence_first else (commands, evidence)
    assert await first.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert await quarantine.release_applied(entry, guild_id="11") is UNCONFIRMED

    assert await second.process_next() is MessageStatus.PROCESSED
    assert await commands.process_next() is None

    async with session.begin():
        assert await quarantine.release_applied(entry, guild_id="11") is RELEASED
        assert await quarantine.release_applied(entry, guild_id="11") is ABSENT
        assert await quarantine.get(entry.id) == entry
        assert (
            await session.scalar(select(DirectoryProgressModel.barrier_revision)) == 4
        )

    assert await commands.process_next() is MessageStatus.PROCESSED
    assert await commands.process_next() is None

    async with session.begin():
        assert (
            await session.scalar(select(DirectoryProgressModel.applied_position)) == 2
        )


async def test_release_only_removes_one_reason_and_guild(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    event = replace(member_observed, stream_position=1)
    following = member_update(event)
    third = member_update(following)
    other = replace(BOUNDARY, guild_id="99")

    async with session.begin():
        for item in (event, following, third):
            await inbox.add(item, subscription=COMMAND)

        first = await admit_observation(quarantine, event, barriers=(BOUNDARY, other))
        second = await admit_observation(quarantine, event, offset=1)
        later = await quarantine.register(
            replace(kafka_record(), offset=2),
            error_code="conflict",
            barriers=(replace(BOUNDARY, first_blocked_position=3),),
        )

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert await quarantine.release_applied(first, guild_id="99") is UNCONFIRMED
        assert await quarantine.release_applied(first, guild_id="11") is RELEASED
        duplicate = await quarantine.register(
            kafka_record(), error_code="duplicate", barriers=(BOUNDARY, other)
        )
        assert duplicate == first

    assert await commands.process_next() is None

    async with session.begin():
        assert await quarantine.release_applied(second, guild_id="11") is RELEASED

    assert await commands.process_next() is MessageStatus.PROCESSED
    assert await commands.process_next() is None

    async with session.begin():
        row = InboxProcessingBarrierModel
        remaining = await session.execute(select(row.quarantine_id, row.scope_key))
        assert set(remaining) == {(first.id, "99"), (later.id, "11")}
        assert (
            await session.scalar(
                select(DirectoryProgressModel.applied_position).where(
                    DirectoryProgressModel.guild_id == "11"
                )
            )
            == 2
        )


async def test_release_requires_contiguous_command_progress(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    event = replace(role_observed, stream_position=2)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)
        entry = await admit_observation(
            quarantine, event, barriers=(replace(BOUNDARY, first_blocked_position=2),)
        )

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert await quarantine.release_applied(entry, guild_id="11") is UNCONFIRMED
        await inbox.add(
            replace(member_observed, stream_position=1), subscription=COMMAND
        )

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert await quarantine.release_applied(entry, guild_id="11") is RELEASED


@pytest.mark.parametrize(
    "change",
    [
        "command_replaced",
        "evidence_replaced",
        "failed",
        "no_receipt",
        "digest",
        "other_event",
    ],
)
async def test_release_refuses_incomplete_or_replaced_proof(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    change: str,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    event = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)
        entry = await admit_observation(quarantine, event)

    assert await commands.process_next() is MessageStatus.PROCESSED
    assert await evidence.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        row = InboxDeliveryModel
        receipt = DirectoryObservationModel

        match change:
            case "command_replaced" | "evidence_replaced":
                target = COMMAND if change == "command_replaced" else EVIDENCE
                await session.execute(
                    update(row).where(row.subscription == target).values(id=uuid4())
                )
            case "failed":
                await session.execute(
                    update(row)
                    .where(row.subscription == EVIDENCE)
                    .values(status=MessageStatus.FAILED)
                )
            case "no_receipt":
                await session.execute(delete(receipt))
            case "digest":
                await session.execute(update(receipt).values(payload_sha256=None))
            case "other_event":
                await session.execute(update(receipt).values(event_id=uuid4()))

        assert await quarantine.release_applied(entry, guild_id="11") is UNCONFIRMED
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is not None
        assert (
            await session.scalar(select(DirectoryProgressModel.barrier_revision)) == 3
        )


async def test_previous_application_requires_reconciliation_even_after_replay(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    event = replace(member_observed, stream_position=1)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        await session.execute(delete(InboxDeliveryModel))
        await inbox.add(event, subscription=COMMAND)
        entry = await admit_observation(quarantine, event)

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert await quarantine.release_applied(entry, guild_id="11") is UNCONFIRMED
        assert (
            await session.scalars(
                select(InboxProcessingBarrierModel.command_delivery_id)
            )
        ).one() is None


async def test_release_checks_admission_and_entry_version(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    event = replace(member_observed, stream_position=1)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)
        refusal = await quarantine.register(
            kafka_record(),
            error_code="unknown",
            barriers=(replace(BOUNDARY, first_blocked_position=None),),
        )

        with pytest.raises(InvalidQuarantineTransitionException):
            await quarantine.release_applied(refusal, guild_id="11")

        await quarantine.admit(refusal, event=event)
        entry = await quarantine.get(refusal.id)
        assert entry is not None

    for stale in (replace(entry, version=0), replace(entry, admitted_event_id=uuid4())):
        with pytest.raises(StaleQuarantineEntryException):
            async with session.begin():
                await quarantine.release_applied(stale, guild_id="11")

    async with session.begin():
        assert await quarantine.release_applied(entry, guild_id="11") is UNCONFIRMED
        assert await quarantine.release_applied(entry, guild_id="99") is ABSENT


async def test_release_retries_atomically_and_only_one_worker_removes_the_barrier(
    event_models: DomainEventModelMapper,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    sessions = await queue_request.get(async_sessionmaker[WriteSession])
    mapper = await queue_request.get(InboxEventMapper)
    retry = await queue_request.get(TransactionRetry)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    event = replace(member_observed, stream_position=1)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)
        entry = await admit_observation(quarantine, event)

    assert await commands.process_next() is MessageStatus.PROCESSED

    interrupted = False

    async def release() -> BarrierReleaseOutcome:
        nonlocal interrupted
        async with sessions.begin() as writer:
            adapter = SQLAlchemyQuarantineAdapter(writer, mapper, event_models)
            outcome = await adapter.release_applied(entry, guild_id="11")

            if not interrupted and outcome is RELEASED:
                interrupted = True
                await writer.execute(
                    text("SELECT crdb_internal.force_error('40001', 'release retry')")
                )

            return outcome

    async with asyncio.timeout(10):
        results = await asyncio.gather(retry.run(release), retry.run(release))

    assert interrupted
    assert set(results) == {
        RELEASED,
        ABSENT,
    }

    async with session.begin():
        assert await quarantine.get(entry.id) == entry
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert (
            await session.scalar(select(DirectoryProgressModel.barrier_revision)) == 3
        )


async def test_two_different_admitted_ids_at_one_position_remain_blocked(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    first = replace(member_observed, stream_position=1)
    other = replace(first, event_id=uuid4(), observation_id=uuid4())

    async with session.begin():
        await inbox.add(first, subscription=COMMAND)
        await inbox.add(other, subscription=COMMAND)
        left = await admit_observation(quarantine, first)
        right = await admit_observation(quarantine, other, offset=1)

    assert await commands.process_next() is None

    async with session.begin():
        for entry in (left, right):
            assert await quarantine.release_applied(entry, guild_id="11") is UNCONFIRMED

        assert set(
            await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        ) == {left.id, right.id}
        assert await session.scalar(select(DirectoryObservationModel.event_id)) is None


async def test_release_preserves_full_width_position(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    position = 2**64 - 1
    event = replace(role_observed, stream_position=position)

    async with session.begin():
        session.add(
            DirectoryProgressModel(guild_id="11", applied_position=position - 1)
        )
        await inbox.add(event, subscription=COMMAND)
        entry = await admit_observation(
            quarantine,
            event,
            barriers=(replace(BOUNDARY, first_blocked_position=position),),
        )

    assert await commands.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert await quarantine.release_applied(entry, guild_id="11") is RELEASED
        assert (
            await session.scalar(select(DirectoryProgressModel.applied_position))
            == position
        )
