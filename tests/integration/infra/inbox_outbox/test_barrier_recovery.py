from dataclasses import replace
from datetime import timedelta

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxCandidateReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from tests.factories.barrier_guard import Guard, acquire, finish, prepare_progress
from tests.factories.barrier_inbox import barrier_processor, filtered_heads
from tests.factories.barrier_queue import add_barriers
from tests.factories.guarded_processor import register_barrier
from tests.factories.guild_barrier import GuildBarrierProbe
from tests.factories.observations import member_update

pytestmark = pytest.mark.migrated_queue
COMMAND = InboxSubscription.COMMAND


async def assert_pending(
    session: AsyncSession, item: GuildMemberObservedIntegrationEvent
) -> None:
    row = InboxDeliveryModel
    async with session.begin():
        deliveries = (
            await session.execute(
                select(
                    row.status,
                    row.failure_count,
                    row.next_attempt_at,
                    row.last_error_code,
                    row.processed_at,
                ).where(row.event_id == item.event_id)
            )
        ).all()
        assert deliveries == [(MessageStatus.PENDING, 0, None, None, None)] * 2


@pytest.mark.parametrize("cached", [False, True])
async def test_barrier_skips_only_one_guild(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    cached: bool,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    reader = await queue_request.get(InboxCandidateReader)
    processors = (
        barrier_processor(await queue_request.get(InboxProcessor)),
        barrier_processor(await queue_request.get(EvidenceInboxProcessor)),
    )

    first = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    other = replace(
        member_update(first),
        guild_id="99",
        user_id="88",
        stream_position=1,
        action="add",
        roles=first.roles,
        joined_at=first.joined_at,
    )

    async with session.begin():
        for item in (first, other):
            await inbox.add(item, subscription=COMMAND)

        if cached:
            for processor in processors:
                page = await processor.selector.read(reader, None)
                assert [key.queue_key for _, key in page.heads] == ["11", "99"]
                processor.selector.load(page)

    await register_barrier(queue_request)

    for processor in processors:
        assert (
            await processor.process_with_recovery(delay_ms=60000)
            is MessageStatus.PROCESSED
        )
        assert await processor.process_with_recovery(delay_ms=60000) is None
        assert not processor._inbox.has_selection

    await assert_pending(session, first)
    row = InboxDeliveryModel
    async with session.begin():
        assert (
            list(
                await session.scalars(
                    select(row.status).where(row.event_id == other.event_id)
                )
            )
            == [MessageStatus.PROCESSED] * 2
        )

        revisions = await acquire(session, Guard.LOCK, "11")
        barrier = InboxProcessingBarrierModel
        await session.execute(delete(barrier).where(barrier.scope_key == "11"))
        await finish(session, Guard.LOCK, revisions, advance=False)

    for processor in processors:
        assert (
            await processor.process_with_recovery(delay_ms=60000)
            is MessageStatus.PROCESSED
        )
        assert await processor.process_with_recovery(delay_ms=60000) is None

    async with session.begin():
        assert (
            list(await session.scalars(select(row.status)))
            == [MessageStatus.PROCESSED] * 4
        )


async def test_late_admission_requires_every_barrier(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)
    processor = barrier_processor(await queue_request.get(InboxProcessor))
    evidence = barrier_processor(await queue_request.get(EvidenceInboxProcessor))

    first = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    later = replace(member_update(first), joined_at=first.joined_at)
    replacement = replace(first, accurate_at=later.accurate_at + timedelta(seconds=1))
    row = InboxDeliveryModel

    async with session.begin():
        await inbox.add(later, subscription=COMMAND)
        await inbox.add(replacement, subscription=COMMAND)
        assert (
            await session.scalar(
                select(row.event_id).order_by(row.event_created_at).limit(1)
            )
            == later.event_id
        )

    await register_barrier(queue_request, 1)
    await register_barrier(queue_request, 2)

    async with session.begin():
        reasons = list(
            await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        )
        assert len(reasons) == 2

    for index, identity in enumerate(reasons):
        async with session.begin():
            revisions = await acquire(session, Guard.LOCK, "11")
            entry = await quarantine.get(identity)
            assert entry is not None
            await quarantine.admit(entry, event=replacement)
            await finish(session, Guard.LOCK, revisions, advance=False)

        async with session.begin():
            for subscription in (COMMAND, InboxSubscription.EVIDENCE):
                heads = filtered_heads(
                    GuildBarrierProbe(session=session), subscription, ()
                )
                eligible = list(await session.scalars(select(heads.c.queue_key)))
                assert eligible == ([] if index == 0 else ["11"])

        expected = None if index == 0 else MessageStatus.PROCESSED
        for target in (processor, evidence):
            assert await target.process_with_recovery(delay_ms=60000) is expected

        if index == 0:
            await assert_pending(session, replacement)

        await assert_pending(session, later)


async def test_handler_failure_still_defers_only_selected_delivery(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    first = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )
    other = replace(member_update(first), guild_id="99")
    async with session.begin():
        await inbox.add(first, subscription=COMMAND)
        await inbox.add(other, subscription=COMMAND)

    await register_barrier(queue_request)
    attempted = []

    async def fail(event: BaseIntegrationEvent) -> None:
        attempted.append(event.event_id)
        raise RuntimeError

    processor = barrier_processor(
        replace(await queue_request.get(InboxProcessor), _handle=fail)
    )
    assert (
        await processor.process_with_recovery(delay_ms=60000) is DeferralOutcome.SAVED
    )
    assert await processor.process_with_recovery(delay_ms=60000) is None
    assert attempted == [other.event_id]
    await assert_pending(session, first)

    async with session.begin():
        row = InboxDeliveryModel
        deferred = (
            await session.scalars(select(row).where(row.event_id == other.event_id))
        ).one()
        assert deferred.failure_count == 1
        assert deferred.last_error_code == "RuntimeError"
        assert deferred.next_attempt_at is not None


async def test_resume_after_blocked_pages(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = barrier_processor(await queue_request.get(InboxProcessor))
    buffer = processor.selector.buffer
    buffer.settings = replace(
        buffer.settings, candidate_batch_size=1, max_candidate_batches=1
    )

    item = member_observed
    async with session.begin():
        for guild in ("1", "2", "3", "4"):
            item = replace(
                member_update(item),
                guild_id=guild,
                stream_position=101,
                action="add",
                roles=member_observed.roles,
            )
            await inbox.add(item, subscription=COMMAND)

    await add_barriers(migration_engine, 1, 3)

    for _ in range(2):
        assert await processor.process_with_recovery(delay_ms=60000) is None
        assert processor.selector.cursor is not None
        assert not processor._inbox.has_selection

    assert (
        await processor.process_with_recovery(delay_ms=60000) is MessageStatus.PROCESSED
    )
    row = InboxDeliveryModel
    async with session.begin():
        state = await session.execute(
            select(
                row.queue_key, row.status, row.failure_count, row.next_attempt_at
            ).order_by(row.queue_key)
        )
        assert state.all() == [
            ("1", MessageStatus.PENDING, 0, None),
            ("2", MessageStatus.PENDING, 0, None),
            ("3", MessageStatus.PENDING, 0, None),
            ("4", MessageStatus.PROCESSED, 0, None),
        ]
