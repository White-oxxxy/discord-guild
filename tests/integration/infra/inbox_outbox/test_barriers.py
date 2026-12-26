import asyncio
from dataclasses import replace
from datetime import timedelta
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.adapters.barrier import (
    InboxBarrierGuard,
    InboxBarrierQuery,
)
from src.infra.adapters.inbox_outbox.adapters.quarantine import (
    SQLAlchemyQuarantineAdapter,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    StaleBarrierRevisionException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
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
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import WriteSession
from tests.factories.observations import member_update
from tests.factories.quarantine_record import kafka_record

COMMAND = InboxSubscription.COMMAND
EVIDENCE = InboxSubscription.EVIDENCE
BOUNDARY = ProcessingBarrier(
    scope=BarrierScope.GUILD, guild_id="11", first_blocked_position=101
)


@pytest.mark.parametrize("kind", [InboxProcessor, EvidenceInboxProcessor])
@pytest.mark.parametrize(
    "change", ["register", "release", "register_after_check", "release_after_check"]
)
async def test_page_change(
    event_models: DomainEventModelMapper,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    kind: type[InboxProcessor],
    change: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = await queue_request.get(AsyncSession)
    sessions = await queue_request.get(async_sessionmaker[WriteSession])
    mapper = await queue_request.get(InboxEventMapper)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(kind)
    selector = processor.selector
    first = replace(
        member_observed, stream_position=101, joined_at=member_observed.observed_at
    )
    other = replace(member_update(first), guild_id="99", joined_at=first.joined_at)
    handled: list[UUID] = []

    async def handle(event: BaseIntegrationEvent) -> None:
        handled.append(event.event_id)

    async def register() -> None:
        async with sessions.begin() as writer:
            await SQLAlchemyQuarantineAdapter(writer, mapper, event_models).register(
                kafka_record(), error_code="conflict", barriers=(BOUNDARY,)
            )

    async def release() -> None:
        async with sessions.begin() as writer:
            await writer.execute(delete(InboxProcessingBarrierModel))

    processor._handle = handle
    async with session.begin():
        for event in (first, other):
            await inbox.add(event, subscription=COMMAND)

    registering = change.startswith("register")
    if not registering:
        await register()

    toggle = register if registering else release
    active = InboxBarrierQuery.active

    async def after_check(reader: AsyncSession) -> bool:
        found = await active(reader)
        assert found is not registering
        await toggle()
        return found

    if change.endswith("_after_check"):
        with monkeypatch.context() as patch:
            patch.setattr(InboxBarrierQuery, "active", staticmethod(after_check))
            page = await selector.read(processor._reader, None)
    else:
        page = await selector.read(processor._reader, None)
        await toggle()

    expected = ["99"] if change == "release" else ["11", "99"]
    assert [key.queue_key for _, key in page.heads] == expected
    selector.load(page)

    assert await processor.process_next() is MessageStatus.PROCESSED
    other_first = registering or change == "release"
    assert handled == [other.event_id if other_first else first.event_id]

    if registering:
        assert await processor.process_next() is None

        async with session.begin():
            row = InboxDeliveryModel
            states = await session.execute(
                select(row.status, row.failure_count, row.next_attempt_at).where(
                    row.event_id == first.event_id
                )
            )
            assert states.all() == [(MessageStatus.PENDING, 0, None)] * 2

        await release()

    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await processor.process_next() is None
    assert len(handled) == 2
    assert set(handled) == {first.event_id, other.event_id}


@pytest.mark.parametrize("subscription", [COMMAND, EVIDENCE])
async def test_only_admitted_replacement_can_pass_all_barriers(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    subscription: InboxSubscription,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)
    reader = await queue_request.get(InboxCandidateReader)
    first = replace(
        member_observed, stream_position=100, joined_at=member_observed.observed_at
    )
    later = replace(
        member_update(first), stream_position=102, joined_at=first.joined_at
    )
    wrong = replace(
        member_update(later), stream_position=101, joined_at=first.joined_at
    )
    admitted = replace(
        member_update(wrong), stream_position=101, joined_at=first.joined_at
    )

    async with session.begin():
        for event in (first, later, wrong, admitted):
            await inbox.add(event, subscription=COMMAND)

        entry = await quarantine.register(
            kafka_record(), error_code="first", barriers=(BOUNDARY,)
        )
        other = await quarantine.register(
            replace(kafka_record(), offset=2), error_code="second", barriers=(BOUNDARY,)
        )
        await quarantine.admit(entry, event=admitted)

    async with session.begin():
        assert await inbox.get_next_pending(subscription=subscription) == first
        await inbox.mark_as_processed(first.event_id, subscription=subscription)
        assert await inbox.get_next_pending(subscription=subscription) is None
        assert await reader.find_batch(subscription=subscription) == ()
        assert await inbox.to_processed(subscription=subscription) == []
        await quarantine.admit(other, event=admitted)

    async with session.begin():
        assert await inbox.get_next_pending(subscription=subscription) == admitted
        await inbox.mark_as_processed(admitted.event_id, subscription=subscription)
        assert await inbox.get_next_pending(subscription=subscription) is None

        row = InboxProcessingBarrierModel
        await session.execute(delete(row).where(row.quarantine_id == entry.id))
        assert await inbox.get_next_pending(subscription=subscription) is None
        assert not inbox.has_selection


@pytest.mark.parametrize("busy", ["processing", "deferred"])
async def test_blocked_predecessor_cannot_be_overtaken_while_busy(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    busy: str,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)
    first = replace(member_observed, stream_position=102)
    admitted = replace(member_update(first), stream_position=101)
    row = InboxDeliveryModel

    async with session.begin():
        await inbox.add(first, subscription=COMMAND)
        await inbox.add(admitted, subscription=COMMAND)
        entry = await quarantine.register(
            kafka_record(), error_code="conflict", barriers=(BOUNDARY,)
        )
        await quarantine.admit(entry, event=admitted)
        statement = update(row).where(row.event_id == first.event_id)

        if busy == "processing":
            statement = statement.values(status=MessageStatus.PROCESSING)
        else:
            statement = statement.values(
                next_attempt_at=func.now() + timedelta(hours=1)
            )

        await session.execute(statement)

    async with session.begin():
        assert await inbox.get_next_pending(subscription=COMMAND) is None
        assert await inbox.to_processed(subscription=COMMAND) == []
        assert not inbox.has_selection


@pytest.mark.parametrize("scope", list(BarrierScope))
async def test_unknown_boundary_blocks_observations_but_preserves_coverage(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    scope: BarrierScope,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)
    barrier = ProcessingBarrier(
        scope=scope, guild_id="11" if scope is BarrierScope.GUILD else None
    )

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)
        await inbox.add(coverage_changed, subscription=COMMAND)
        await quarantine.register(
            kafka_record(), error_code="unknown", barriers=(barrier,)
        )

    async with session.begin():
        assert await inbox.to_processed(subscription=COMMAND) == [coverage_changed]
        assert await inbox.get_next_pending(subscription=COMMAND) is None


@pytest.mark.parametrize("kind", [InboxProcessor, EvidenceInboxProcessor])
async def test_registration_committed_during_claim_prevents_handler(
    event_models: DomainEventModelMapper,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    kind: type[InboxProcessor],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = await queue_request.get(AsyncSession)
    sessions = await queue_request.get(async_sessionmaker[WriteSession])
    mapper = await queue_request.get(InboxEventMapper)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(kind)
    event = replace(
        member_observed, stream_position=101, joined_at=member_observed.observed_at
    )

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)
        session.add(DirectoryProgressModel(guild_id="11", applied_position=100))

    registered = False
    acquire = InboxBarrierGuard.acquire

    async def register_first(guard: InboxBarrierGuard, guild_id: str) -> int:
        nonlocal registered
        if guard._session is session and not registered:
            async with sessions.begin() as writer:
                await SQLAlchemyQuarantineAdapter(
                    writer, mapper, event_models
                ).register(kafka_record(), error_code="late", barriers=(BOUNDARY,))
            registered = True

        return await acquire(guard, guild_id)

    monkeypatch.setattr(InboxBarrierGuard, "acquire", register_first)

    assert await processor.process_next() is None
    assert registered
    assert not inbox.has_selection

    async with session.begin():
        assert await session.scalar(select(DomainEventModel.event_id)) is None
        assert await session.scalar(select(OutboxMessageModel.event_id)) is None
        assert (await session.scalars(select(InboxDeliveryModel.status))).all() == [
            MessageStatus.PENDING,
            MessageStatus.PENDING,
        ]
        progress = (await session.scalars(select(DirectoryProgressModel))).one()
        assert progress.barrier_revision == 1
        assert progress.applied_position == 100

        quarantine = await queue_request.get(Quarantine)
        identity = (await session.scalars(select(KafkaQuarantineModel.id))).one()
        entry = await quarantine.get(identity)
        assert entry is not None
        await quarantine.admit(entry, event=event)

    other = EvidenceInboxProcessor if kind is InboxProcessor else InboxProcessor
    assert await processor.process_next() is MessageStatus.PROCESSED
    assert (
        await (await queue_request.get(other)).process_next() is MessageStatus.PROCESSED
    )
    assert await processor.process_next() is None

    async with session.begin():
        current = await session.execute(
            select(
                DirectoryProgressModel.applied_position,
                DirectoryProgressModel.barrier_revision,
            )
        )
        assert current.one() == (101, 3)
        assert await session.scalar(select(DomainEventModel.event_id)) is not None
        assert await session.scalar(select(OutboxMessageModel.event_id)) is not None
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is not None


async def test_stale_revision_rolls_back_registration(
    queue_request: AsyncContainer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = await queue_request.get(AsyncSession)
    quarantine = await queue_request.get(Quarantine)
    advance = InboxBarrierGuard.advance

    async def stale(guard: InboxBarrierGuard, guild_id: str, revision: int) -> None:
        await advance(guard, guild_id, revision + 1)

    monkeypatch.setattr(InboxBarrierGuard, "advance", stale)

    with pytest.raises(StaleBarrierRevisionException):
        async with session.begin():
            await quarantine.register(
                kafka_record(), error_code="conflict", barriers=(BOUNDARY,)
            )

    async with session.begin():
        assert await session.scalar(select(KafkaQuarantineModel.id)) is None
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert await session.scalar(select(DirectoryProgressModel.guild_id)) is None


async def test_locked_permitted_head_does_not_block_another_guild(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    sessions = await queue_request.get(async_sessionmaker[WriteSession])
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)
    event = replace(member_observed, stream_position=100)
    other = replace(member_update(event), guild_id="99")

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)
        await inbox.add(other, subscription=COMMAND)
        await quarantine.register(
            kafka_record(), error_code="conflict", barriers=(BOUNDARY,)
        )

    async with sessions.begin() as writer:
        await writer.execute(
            update(InboxDeliveryModel)
            .where(InboxDeliveryModel.event_id == event.event_id)
            .values(status=MessageStatus.PROCESSING)
        )

        async with asyncio.timeout(5), session.begin():
            assert await inbox.get_next_pending(subscription=COMMAND) == other
            await inbox.mark_as_processed(other.event_id, subscription=COMMAND)


async def test_unknown_route_allows_only_contiguous_progress_for_each_guild(
    queue_request: AsyncContainer,
    quarantined_member: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    first = quarantined_member
    later = replace(member_update(first), stream_position=3, joined_at=first.joined_at)
    other = replace(member_update(later), guild_id="99", stream_position=1)
    pending = ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True)

    async with session.begin():
        await quarantine.register(
            kafka_record(), error_code="schema", barriers=(pending,)
        )

        for event in (later, first, other):
            await inbox.add(event, subscription=COMMAND)

    assert await evidence.process_next() is None
    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await processor.process_next() is None
    assert await evidence.process_next() is MessageStatus.PROCESSED
    assert await evidence.process_next() is None

    async with session.begin():
        progress = DirectoryProgressModel
        assert sorted(
            (
                await session.execute(
                    select(progress.guild_id, progress.applied_position)
                )
            ).all()
        ) == [("11", 1), ("99", 1)]

        waiting = await session.scalars(
            select(InboxDeliveryModel.status).where(
                InboxDeliveryModel.event_id == later.event_id
            )
        )
        assert waiting.all() == [MessageStatus.PENDING, MessageStatus.PENDING]
        assert await InboxBarrierQuery.restricts(session, "11")
        assert await InboxBarrierQuery.restricts(session, "99")

        await inbox.add(member_update(first), subscription=COMMAND)

    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await processor.process_next() is MessageStatus.PROCESSED
    assert await evidence.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        assert (
            await session.scalar(
                select(progress.applied_position).where(progress.guild_id == "11")
            )
            == 3
        )
        assert await InboxBarrierQuery.active(session)
