import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import call, patch
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.command.member.revise_member_history.command import (
    ReviseMemberHistoryCommand,
)
from src.application.command.member.revise_member_history.handler import (
    ReviseMemberHistoryCommandHandler,
)
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.event.member import (
    GuildMemberFactDomainEvent,
    GuildMemberLeftDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleEndingTimeConfirmedDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.event_store.base import (
    AggregateType,
    EventStore,
    SequenceEntry,
    StreamAppend,
    StreamKey,
)
from src.domain.event_store.exception import InvalidEventBatchException
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.values.member.base import Source
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.event_store.sequences import EventSequences
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import AggregateStreamModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.member_audit import MemberAuditEvidenceModel
from src.infra.db.models.member_role import ActiveMemberRoleModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.history import roles
from tests.factories.observations import member_update
from tests.fixtures.inbox_outbox import process_after_rollback
from tests.ioc.database import engine_provider

MEMBER = StreamKey(
    aggregate_type=AggregateType.GUILD_MEMBER,
    guild_id="11",
    entity_id="22",
)


async def test_revisions_survive_outbox_cleanup_and_partial_pages(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
) -> None:
    convertor = await queue_request.get(DirectoryEventConvertor)
    session = await queue_request.get(AsyncSession)
    directory = await queue_request.get(DirectoryObservationHandler)
    revise = await queue_request.get(ReviseMemberHistoryCommandHandler)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    outbox = await queue_request.get(Outbox)
    departure = replace(member_update(member_observed), action="remove")
    rejoin = replace(
        member_update(departure), action="add", roles=member_observed.roles
    )
    kick = replace(member_audit, action="kick", added_role_ids=(), removed_role_ids=())

    async with session.begin():
        for event in (member_observed, departure, rejoin, kick):
            await directory.handle(event)

        stream = await store.find_stream(MEMBER)
        assert stream is not None
        original = await store.load(stream)
        first_role = next(
            event
            for event in original
            if isinstance(event, MemberRoleDiscoveredDomainEvent)
        )
        left = next(
            event for event in original if isinstance(event, GuildMemberLeftDomainEvent)
        )
        assert await session.scalar(select(MemberAuditEvidenceModel.fact_ids)) == [
            str(left.id)
        ]
        start = await journal.latest_position("11")
        assert start == 9
        await session.execute(delete(OutboxMessageModel))

    correction = ReviseMemberHistoryCommand(
        guild_id="11",
        user_id="22",
        observation_id=uuid4(),
        source="reconciliation",
        source_key="review:1",
        delivery="import",
        stream_position=kick.stream_position + 1,
        observed_at=kick.observed_at,
        fact_id=original[0].id,
        expected_version=len(original),
        action="correct",
        occurred_at=member_observed.observed_at - timedelta(days=2),
    )
    role_correction = replace(
        correction,
        fact_id=first_role.id,
        observation_id=uuid4(),
        source_key="review:2",
        stream_position=correction.stream_position + 1,
        expected_version=len(original) + 1,
        occurred_at=member_observed.observed_at - timedelta(days=1),
    )
    retract = replace(
        correction,
        action="retract",
        occurred_at=None,
        observation_id=uuid4(),
        source_key="review:3",
        stream_position=correction.stream_position + 2,
        expected_version=len(original) + 2,
    )

    for command in (correction, role_correction, retract):
        async with session.begin():
            await revise.handle(command)

    async with session.begin():
        for command in (correction, role_correction, retract):
            await revise.handle(command)

        end = await journal.latest_position("11")
        assert end == start + 8
        assert await session.scalar(select(MemberAuditEvidenceModel.fact_ids)) == []
        assert (
            await session.scalar(select(MemberAuditEvidenceModel.membership_id)) is None
        )
        assert set(await session.scalars(select(ActiveMemberRoleModel.role_id))) == {
            "33",
            "44",
        }

        history = await store.load(stream)
        restored = GuildMemberAggregate.rehydrate(history)
        assert restored.roles == roles("33", "44")
        assert restored.last_observation is not None
        assert restored.last_observation.observation_id == rejoin.observation_id
        assert restored.pull_events() == []

        published = await outbox.to_publish()
        assert len(published) == 8
        await session.execute(delete(OutboxMessageModel))

    async with session.begin():
        assert await session.scalar(select(OutboxMessageModel)) is None
        first = await journal.read_page("11", after=start, through=end, limit=3)
        second = await journal.read_page("11", after=start + 3, through=end, limit=5)
        replay = first + second
        assert replay == await journal.read_page(
            "11", after=start, through=end, limit=10
        )
        assert [row.stream_position for row in replay] == list(
            range(start + 1, end + 1)
        )
        assert all(row.event_id.version == 7 for row in replay)
        assert {event.event_id: event for event in published} == {
            row.event_id: convertor.to_outbox_event(row) for row in replay
        }
        assert all(row.retracted for row in replay[2:])
        assert replay[0].action == replay[2].action == "joined"
        assert replay[1].action == replay[3].action == "assigned"
        assert replay[3].revision == 3
        assert replay[3].occurred_at == role_correction.occurred_at
        assert replay[3].supporting_observation_ids == (
            role_correction.observation_id,
            retract.observation_id,
        )


@pytest.mark.parametrize("correct_exit", [False, True], ids=["retract", "correct-exit"])
async def test_revision_rollback_after_partial_outbox_write(
    correct_exit: bool,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    directory = await queue_request.get(DirectoryObservationHandler)
    revise = await queue_request.get(ReviseMemberHistoryCommandHandler)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    outbox = await queue_request.get(Outbox)
    departure = replace(member_update(member_observed), action="remove")
    kick = replace(member_audit, action="kick", added_role_ids=(), removed_role_ids=())

    async with session.begin():
        for event in (member_observed, departure, kick):
            await directory.handle(event)

        stream = await store.find_stream(MEMBER)
        assert stream is not None
        original = await store.load(stream)
        assert isinstance(original[-1], GuildMemberLeftDomainEvent)
        start = await journal.latest_position("11")
        await session.execute(delete(OutboxMessageModel))

    exact = departure.observed_at - timedelta(milliseconds=500)
    expected_count = 3 if correct_exit else start
    expected_audit = [str(original[-1].id)] if correct_exit else []

    command = ReviseMemberHistoryCommand(
        guild_id="11",
        user_id="22",
        observation_id=uuid4(),
        source="reconciliation",
        source_key="review:1",
        delivery="import",
        stream_position=kick.stream_position + 1,
        observed_at=kick.observed_at,
        fact_id=original[-1].id if correct_exit else original[0].id,
        expected_version=len(original),
        action="correct" if correct_exit else "retract",
        occurred_at=exact if correct_exit else None,
    )

    inbox = await queue_request.get(Inbox)
    manager = await queue_request.get(TransactionalManager)

    async with manager.transaction():
        await inbox.add(kick, subscription=InboxSubscription.COMMAND)

    async def apply_review(trigger: BaseIntegrationEvent) -> None:
        assert trigger.event_id == kick.event_id
        await revise.handle(command)

    processor = InboxProcessor(
        inbox,
        manager,
        apply_review,
        await queue_request.get(InboxCandidateReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=InboxSubscription.COMMAND,
    )

    async def fail(events: tuple[BaseIntegrationEvent, ...]) -> None:
        assert len(events) == expected_count
        await outbox.add(events[0])
        assert (
            await session.scalar(select(OutboxMessageModel.event_id))
            == events[0].event_id
        )
        assert (
            await session.scalar(select(MemberAuditEvidenceModel.fact_ids))
            == expected_audit
        )
        assert await journal.latest_position("11") == start + len(events)
        raise RuntimeError("interrupted")

    with (
        patch.object(outbox, "add_many", side_effect=fail),
        pytest.raises(RuntimeError, match="interrupted"),
    ):
        await processor.process_next()

    async with session.begin():
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PENDING
        )
        assert await store.load(stream) == original
        assert await journal.latest_position("11") == start
        assert await session.scalar(select(MemberAuditEvidenceModel.fact_ids)) == [
            str(original[-1].id)
        ]
        assert await session.scalar(select(OutboxMessageModel)) is None
        assert not await store.has_observation(stream, command.observation_id)

        member = GuildMemberAggregate.rehydrate(original)
        evidence = replace(
            original[-1].observation,
            observation_id=command.observation_id,
            source=Source.RECONCILIATION,
        )

        if correct_exit:
            revisions = MemberRevisionFactory.corrections(
                original, command.fact_id, evidence, occurred_at=exact
            )
        else:
            revisions = MemberRevisionFactory.retraction(
                original, command.fact_id, evidence
            )

        for revision in revisions:
            member.observe(revision)

        with pytest.raises(InvalidEventBatchException):
            await store.save(
                member.pull_events()[:-1], expected_version=member.loaded_version
            )

        assert await store.load(stream) == original

    assert await process_after_rollback(processor) == MessageStatus.PROCESSED
    assert await processor.process_next() is None

    async with session.begin():
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PROCESSED
        )
        assert await journal.latest_position("11") == start + expected_count
        assert len(await outbox.to_publish()) == expected_count
        assert await store.has_observation(stream, command.observation_id)
        assert len(await store.load(stream)) == len(original) + expected_count


async def test_departure_corrections_replay_across_page_boundaries(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    convertor = await queue_request.get(DirectoryEventConvertor)
    session = await queue_request.get(AsyncSession)
    directory = await queue_request.get(DirectoryObservationHandler)
    revise = await queue_request.get(ReviseMemberHistoryCommandHandler)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    outbox = await queue_request.get(Outbox)
    departure = replace(member_update(member_observed), action="remove")
    rejoin = replace(
        member_update(departure), action="add", roles=member_observed.roles
    )

    async with session.begin():
        for event in (member_observed, departure, rejoin):
            await directory.handle(event)

        stream = await store.find_stream(MEMBER)
        assert stream is not None
        original = await store.load(stream)
        left = next(
            event for event in original if isinstance(event, GuildMemberLeftDomainEvent)
        )
        start = await journal.latest_position("11")
        await session.execute(delete(OutboxMessageModel))

    first = ReviseMemberHistoryCommand(
        guild_id="11",
        user_id="22",
        observation_id=uuid4(),
        source="reconciliation",
        source_key="review:1",
        delivery="import",
        stream_position=rejoin.stream_position + 1,
        observed_at=rejoin.observed_at,
        fact_id=left.id,
        expected_version=len(original),
        action="correct",
        occurred_at=departure.observed_at - timedelta(milliseconds=500),
    )
    second = replace(
        first,
        observation_id=uuid4(),
        source_key="review:2",
        stream_position=first.stream_position + 1,
        expected_version=len(original) + 3,
        occurred_at=departure.observed_at - timedelta(milliseconds=250),
    )

    for command in (first, second, first, second):
        async with session.begin():
            await revise.handle(command)

    async with session.begin():
        end = await journal.latest_position("11")
        assert end == start + 6
        history = await store.load(stream)
        assert history[: len(original)] == original
        assert len(history) == len(original) + 6
        restored = GuildMemberAggregate.rehydrate(history)
        assert restored.last_observation is not None
        assert restored.last_observation.observation_id == rejoin.observation_id
        assert restored.roles == roles("33", "44")
        assert restored.pull_events() == []
        assert set(await session.scalars(select(ActiveMemberRoleModel.role_id))) == {
            "33",
            "44",
        }

        published = await outbox.to_publish()
        assert len(published) == 6
        await session.execute(delete(OutboxMessageModel))

    async with session.begin():
        assert await session.scalar(select(OutboxMessageModel)) is None
        replay = []
        for offset in range(0, 6, 2):
            replay.extend(
                await journal.read_page(
                    "11", after=start + offset, through=end, limit=2
                )
            )

        assert [row.stream_position for row in replay] == list(
            range(start + 1, end + 1)
        )
        assert [row.action for row in replay] == [
            "left",
            "membership_ended",
            "membership_ended",
        ] * 2
        assert [row.fact_id for row in replay[:3]] == [
            row.fact_id for row in replay[3:]
        ]
        assert replay[0].fact_id == left.id
        assert all(row.observation_id == departure.observation_id for row in replay)
        assert all(row.observed_at == departure.observed_at for row in replay)
        assert all(row.event_id.version == 7 for row in replay)

        for index, review in enumerate((first, second)):
            group = replay[index * 3 : index * 3 + 3]
            evidence = (first.observation_id, second.observation_id)[: index + 1]
            assert all(row.revision == index + 2 for row in group)
            assert all(row.occurred_at == review.occurred_at for row in group)
            assert all(row.supporting_observation_ids == evidence for row in group)

        assert {event.event_id: event for event in published} == {
            row.event_id: convertor.to_outbox_event(row) for row in replay
        }


async def _insert_legacy_confirmation(
    session: AsyncSession,
    event_models: DomainEventModelMapper,
    sequences: EventSequences,
    legacy: MemberFactTimeConfirmedDomainEvent,
) -> SequenceEntry:
    model = event_models.to_orm(
        legacy, observation_id=legacy.observation.observation_id
    )
    session.add(model)
    await session.execute(
        update(AggregateStreamModel)
        .where(AggregateStreamModel.aggregate_id == legacy.aggregate_id.value)
        .values(current_version=legacy.aggregate_version.value)
    )
    await session.flush()
    (entry,) = await sequences.append([(legacy, model)])

    return entry


@pytest.mark.parametrize("confirm_exit", [True, False], ids=["exit", "role-ending"])
async def test_stored_single_confirmation_before_group_correction(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    event_models: DomainEventModelMapper,
    confirm_exit: bool,
) -> None:
    convertor = await queue_request.get(DirectoryEventConvertor)
    session = await queue_request.get(AsyncSession)
    directory = await queue_request.get(DirectoryObservationHandler)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    sequences = await queue_request.get(EventSequences)
    revise = await queue_request.get(ReviseMemberHistoryCommandHandler)
    departure = replace(member_update(member_observed), action="remove")

    async with session.begin():
        await directory.handle(member_observed)
        await directory.handle(departure)
        stream = await store.find_stream(MEMBER)
        assert stream is not None
        original = await store.load(stream)
        ending, left = original[-2:]
        assert isinstance(ending, MemberRoleEndedWithMembershipDomainEvent)
        assert isinstance(left, GuildMemberLeftDomainEvent)
        start = await journal.latest_position("11")
        target = left if confirm_exit else ending
        evidence = replace(
            left.observation,
            observation_id=uuid4(),
            position=departure.stream_position + 1,
            observed_at=departure.observed_at + timedelta(seconds=1),
        )
        legacy = MemberFactTimeConfirmedDomainEvent(
            aggregate_id=stream,
            aggregate_version=left.aggregate_version.bump(),
            membership_id=left.membership_id,
            fact_id=target.id,
            observation=evidence,
            occurred_at=departure.observed_at - timedelta(milliseconds=500),
            revision=2,
        )

        with pytest.raises(InvalidEventBatchException):
            await store.save([legacy], expected_version=left.aggregate_version)

        assert await store.load(stream) == original
        assert await journal.latest_position("11") == start

        entry = await _insert_legacy_confirmation(
            session, event_models, sequences, legacy
        )
        await session.execute(delete(OutboxMessageModel))

    async with session.begin():
        stored = [*original, legacy]
        assert await store.load(stream) == stored
        assert await store.load_many([stream]) == {stream: stored}
        assert GuildMemberAggregate.rehydrate(stored).pull_events() == []
        (prior,) = await journal.read_page(
            "11", after=start, through=start + 1, limit=1
        )
        assert prior.event_id == entry.id
        assert prior.fact_id == target.id
        assert prior.occurred_at == legacy.occurred_at
        assert prior.supporting_observation_ids == (evidence.observation_id,)
        assert await session.scalar(select(OutboxMessageModel)) is None

    command = ReviseMemberHistoryCommand(
        guild_id="11",
        user_id="22",
        observation_id=uuid4(),
        source="reconciliation",
        source_key="review:1",
        delivery="import",
        stream_position=evidence.position + 1,
        observed_at=evidence.observed_at,
        fact_id=left.id,
        expected_version=len(stored),
        action="correct",
        occurred_at=departure.observed_at - timedelta(milliseconds=250),
    )

    async with session.begin():
        await revise.handle(command)

    async with session.begin():
        await revise.handle(command)
        assert (
            await store.load(stream, through_version=legacy.aggregate_version) == stored
        )
        end = await journal.latest_position("11")
        assert end == start + 4
        replay = await journal.read_page("11", after=start, through=end, limit=4)
        assert replay[0] == prior
        assert [row.revision for row in replay[1:]] == (
            [3, 2, 2] if confirm_exit else [2, 2, 3]
        )

        for row in replay[1:]:
            assert row.occurred_at == command.occurred_at
            assert row.supporting_observation_ids == (
                (evidence.observation_id, command.observation_id)
                if row.fact_id == target.id
                else (command.observation_id,)
            )

        outbox = await queue_request.get(Outbox)
        published = await outbox.to_publish()
        assert len(published) == 3
        assert {event.event_id: event for event in published} == {
            row.event_id: convertor.to_outbox_event(row) for row in replay[1:]
        }


async def test_role_endings_rollback_retry_and_replay_after_legacy_exit(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    event_models: DomainEventModelMapper,
) -> None:
    convertor = await queue_request.get(DirectoryEventConvertor)
    session = await queue_request.get(AsyncSession)
    directory = await queue_request.get(DirectoryObservationHandler)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    sequences = await queue_request.get(EventSequences)
    revise = await queue_request.get(ReviseMemberHistoryCommandHandler)
    outbox = await queue_request.get(Outbox)
    departure = replace(member_update(member_observed), action="remove")

    async with session.begin():
        await directory.handle(member_observed)
        await directory.handle(departure)
        stream = await store.find_stream(MEMBER)
        assert stream is not None
        original = await store.load(stream)
        first, second, left = original[-3:]
        assert isinstance(first, MemberRoleEndedWithMembershipDomainEvent)
        assert isinstance(second, MemberRoleEndedWithMembershipDomainEvent)
        assert isinstance(left, GuildMemberLeftDomainEvent)

        evidence = replace(
            left.observation,
            observation_id=uuid4(),
            position=departure.stream_position + 1,
            observed_at=departure.observed_at + timedelta(seconds=1),
        )
        legacy = MemberFactTimeConfirmedDomainEvent(
            aggregate_id=stream,
            aggregate_version=left.aggregate_version.bump(),
            membership_id=left.membership_id,
            fact_id=left.id,
            observation=evidence,
            occurred_at=departure.observed_at - timedelta(milliseconds=500),
            revision=2,
        )
        entry = await _insert_legacy_confirmation(
            session, event_models, sequences, legacy
        )
        await session.execute(delete(OutboxMessageModel))

    command = ReviseMemberHistoryCommand(
        guild_id="11",
        user_id="22",
        observation_id=uuid4(),
        source="reconciliation",
        source_key="review:2",
        delivery="import",
        stream_position=evidence.position + 1,
        observed_at=evidence.observed_at,
        fact_id=left.id,
        expected_version=legacy.aggregate_version.value,
        action="complete_role_endings",
        occurred_at=legacy.occurred_at,
    )

    async def interrupt(events: tuple[BaseIntegrationEvent, ...]) -> None:
        assert len(events) == 2
        await outbox.add(events[0])
        assert (
            await session.scalar(select(OutboxMessageModel.event_id))
            == events[0].event_id
        )
        assert await journal.latest_position("11") == entry.position + 2
        raise RuntimeError("interrupted")

    with (
        patch.object(outbox, "add_many", side_effect=interrupt),
        pytest.raises(RuntimeError, match="interrupted"),
    ):
        async with session.begin():
            await revise.handle(command)

    async with session.begin():
        assert await store.load(stream) == [*original, legacy]
        assert not await store.has_observation(stream, command.observation_id)
        assert await journal.latest_position("11") == entry.position
        assert await session.scalar(select(OutboxMessageModel)) is None
        await revise.handle(command)

    async with session.begin():
        await revise.handle(command)
        stored = await store.load(stream)
        assert stored[:-2] == [*original, legacy]
        for event, ending in zip(stored[-2:], (first, second), strict=True):
            assert isinstance(event, MemberRoleEndingTimeConfirmedDomainEvent)
            assert event.departure_fact_id == left.id
            assert event.fact_id == ending.id

        pending = await session.scalars(
            select(OutboxMessageModel.event_id).with_for_update()
        )
        published = await outbox.to_publish()
        assert {event.event_id for event in published} == set(pending)
        assert len(published) == 2
        await session.execute(delete(OutboxMessageModel))

    async with session.begin():
        end = await journal.latest_position("11")
        assert end == entry.position + 2
        assert await session.scalar(select(OutboxMessageModel)) is None

        for offset, ending in enumerate((first, second)):
            (row,) = await journal.read_page(
                "11", after=entry.position + offset, through=end, limit=1
            )
            assert row.stream_position == entry.position + offset + 1
            assert row.fact_id == ending.id
            assert row.action == "membership_ended"
            assert row.revision == 2
            assert row.occurred_at == legacy.occurred_at
            assert row.observation_id == left.observation.observation_id
            assert row.supporting_observation_ids == (command.observation_id,)
            assert (
                row.correction_reason
                == MemberRoleEndingTimeConfirmedDomainEvent.event_name
            )
            assert convertor.to_outbox_event(row) in published


async def _prepare_pending_presence(
    request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> tuple[GuildMemberObservedIntegrationEvent, ReviseMemberHistoryCommand]:
    session = await request.get(AsyncSession)
    inbox = await request.get(Inbox)
    commands = await request.get(InboxProcessor)
    evidence = await request.get(EvidenceInboxProcessor)
    store = await request.get(EventStore)

    opening = replace(member_observed, stream_position=1, roles=None)
    original = replace(
        member_update(opening), joined_at=opening.observed_at - timedelta(days=1)
    )
    repeated = replace(
        member_update(original),
        roles=member_observed.roles,
        joined_at=original.joined_at,
    )
    departure = replace(member_update(repeated), action="remove")

    for event in (opening, original, repeated, departure):
        async with session.begin():
            await inbox.add(event, subscription=InboxSubscription.COMMAND)

        assert await commands.process_next() == MessageStatus.PROCESSED

        if event is original:
            assert await evidence.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        member = await store.find_stream(MEMBER)
        assert member is not None
        history = await store.load(member)
        await session.execute(delete(OutboxMessageModel))

    command = ReviseMemberHistoryCommand(
        guild_id="11",
        user_id="22",
        observation_id=uuid4(),
        source="reconciliation",
        source_key="review:1",
        delivery="import",
        stream_position=departure.stream_position + 1,
        observed_at=departure.observed_at + timedelta(seconds=1),
        fact_id=history[0].id,
        expected_version=len(history),
        action="retract",
    )

    return repeated, command


async def test_retraction_and_presence_withdrawal_commit_together(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    store = await queue_request.get(EventStore)
    revise = await queue_request.get(ReviseMemberHistoryCommandHandler)
    journal = await queue_request.get(MemberHistoryReader)
    outbox = await queue_request.get(Outbox)

    repeated, command = await _prepare_pending_presence(queue_request, member_observed)
    assert await evidence.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        member = await store.find_stream(MEMBER)
        stream = await store.find_stream(
            replace(MEMBER, aggregate_type=AggregateType.MEMBER_EVIDENCE)
        )
        assert member is not None
        assert stream is not None
        before = await store.load_many([member, stream])
        initial = MemberEvidenceAggregate.rehydrate(before[stream])
        assert len(initial.confirmed) == 1
        start = await journal.latest_position("11")

    count = sum(
        isinstance(event, GuildMemberFactDomainEvent) for event in before[member]
    )

    async def fail(events: tuple[BaseIntegrationEvent, ...]) -> None:
        assert len(events) == count
        assert await store.has_observation(stream, command.observation_id)
        await outbox.add(events[0])
        raise RuntimeError("interrupt withdrawal")

    with (
        patch.object(outbox, "add_many", side_effect=fail),
        pytest.raises(RuntimeError, match="interrupt withdrawal"),
    ):
        async with session.begin():
            await revise.handle(command)

    async with session.begin():
        assert await store.load_many([member, stream]) == before
        assert await journal.latest_position("11") == start
        assert await session.scalar(select(OutboxMessageModel)) is None

    async with session.begin():
        await revise.handle(command)

    async with session.begin():
        await revise.handle(command)
        after = await store.load(stream)
        assert after[:-1] == before[stream]
        withdrawal = after[-1]
        assert isinstance(withdrawal, MemberEvidenceInvalidatedDomainEvent)
        assert withdrawal.observation_id == repeated.observation_id
        restored = MemberEvidenceAggregate.rehydrate(after)
        assert restored.active == initial.active
        assert restored.confirmed == {}
        assert await journal.latest_position("11") == start + count
        pending = await session.scalars(
            select(OutboxMessageModel.event_id).with_for_update()
        )
        published = await outbox.to_publish()
        assert {event.event_id for event in published} == set(pending)
        assert len(published) == count


@pytest.mark.parametrize(
    "confirm_first", [True, False], ids=["confirm-first", "retract-first"]
)
async def test_presence_racing_with_retraction(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    confirm_first: bool,
) -> None:
    repeated, command = await _prepare_pending_presence(queue_request, member_observed)
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    revise = await queue_request.get(ReviseMemberHistoryCommandHandler)
    retry = await queue_request.get(TransactionRetry)

    async with session.begin():
        member = await store.find_stream(MEMBER)
        stream = await store.find_stream(
            replace(MEMBER, aggregate_type=AggregateType.MEMBER_EVIDENCE)
        )
        assert member is not None
        assert stream is not None
        (original,) = await store.load(stream)
        start = await journal.latest_position("11")
        facts = [
            event.id
            for event in await store.load(member)
            if isinstance(event, GuildMemberFactDomainEvent)
        ]

    async def retract() -> None:
        async with session.begin():
            await revise.handle(command)

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        processor = await request.get(EvidenceInboxProcessor)
        delayed = store if confirm_first else await request.get(EventStore)
        save = delayed.save_batch
        ready = asyncio.Event()
        committed = asyncio.Event()

        async def pause_before_write(
            streams: list[StreamAppend], *, observation_id: UUID | None = None
        ) -> list[SequenceEntry]:
            ready.set()
            await committed.wait()
            return await save(streams, observation_id=observation_id)

        async def confirm() -> None:
            assert await processor.process_next() == MessageStatus.PROCESSED

        async def withdraw() -> None:
            await retry.run(retract)

        first, second = (confirm, withdraw) if confirm_first else (withdraw, confirm)

        with (
            patch.object(delayed, "save_batch", side_effect=pause_before_write),
            patch.object(delayed, "load", wraps=delayed.load) as reads,
        ):
            async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
                tasks.create_task(second())
                await ready.wait()
                await first()
                committed.set()

            assert reads.await_args_list.count(call(stream)) >= 2

    async with session.begin():
        history = await store.load(stream)
        assert history[0] == original
        if confirm_first:
            _, confirmation, withdrawal = history
            assert isinstance(confirmation, MemberPresenceConfirmedDomainEvent)
            assert (
                confirmation.evidence.observation.observation_id
                == repeated.observation_id
            )
            assert isinstance(withdrawal, MemberEvidenceInvalidatedDomainEvent)
            assert withdrawal.observation_id == repeated.observation_id
        else:
            assert history == [original]

        restored = MemberEvidenceAggregate.rehydrate(history)
        assert restored.confirmed == {}
        assert len(restored.active) == 1
        assert len(await store.load(member)) == command.expected_version + len(facts)

        end = await journal.latest_position("11")
        assert end == start + len(facts)
        rows = await journal.read_page("11", after=start, through=end, limit=len(facts))
        assert [row.fact_id for row in rows] == facts
        assert all(row.retracted for row in rows)
        assert list(range(start + 1, end + 1)) == [row.stream_position for row in rows]
        published = await session.scalars(select(OutboxMessageModel.event_id))
        assert set(published) == {row.event_id for row in rows}
