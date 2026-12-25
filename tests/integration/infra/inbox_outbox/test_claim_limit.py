from dataclasses import replace
from unittest.mock import patch
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import prepare_progress
from tests.factories.barrier_inbox import CandidateKeyInboxAdapter
from tests.factories.barrier_queue import add_barriers
from tests.factories.claim_contention import cached_processor, measure_claim
from tests.factories.claim_limit import ClaimLimit, ClaimWait, limited_processor
from tests.factories.observations import member_update
from tests.factories.page_search import page_search


@pytest.mark.migrated_queue
@pytest.mark.parametrize(
    "limit", [ClaimLimit.LOCK, ClaimLimit.STATEMENT, ClaimLimit.CLIENT]
)
async def test_runner_claim_limit(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    limit: ClaimLimit,
) -> None:
    trace = await measure_claim(
        queue_request,
        migration_engine,
        member_observed,
        hold_ms=1500,
        candidate_key=True,
        limit=limit,
    )
    print(trace)
    assert trace.wait.skips == int(limit is not ClaimLimit.LOCK)
    assert trace.before_release is (limit is not ClaimLimit.LOCK)
    assert trace.timeouts == 0
    assert trace.polls == 1
    if limit is not ClaimLimit.CLIENT:
        assert trace.invalidations == trace.connects == 0


@pytest.mark.migrated_queue
@pytest.mark.parametrize("limit", [ClaimLimit.STATEMENT, ClaimLimit.CLIENT])
async def test_slow_claims_roll_back_and_remain_available(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    limit: ClaimLimit,
) -> None:
    await prepare_progress(migration_engine)
    await add_barriers(migration_engine, 77, 77)

    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    other = replace(member_update(member_observed), guild_id="99", user_id="88")
    async with session.begin():
        for item in (member_observed, other):
            await inbox.add(item, subscription=InboxSubscription.COMMAND)

    handled: list[UUID] = []
    selected: list[UUID] = []
    claim = CandidateKeyInboxAdapter.claim

    async def slow(
        adapter: CandidateKeyInboxAdapter, candidate: InboxCandidate
    ) -> BaseIntegrationEvent:
        result = await claim(adapter, candidate)
        assert result is not None
        selected.append(result.event_id)
        await session.execute(text("SELECT pg_sleep(0.8)"))
        return result

    async def record(event: BaseIntegrationEvent) -> None:
        handled.append(event.event_id)

    wait = ClaimWait(mode=limit, limit_ms=500)
    with page_search("preflight"):
        base = await cached_processor(queue_request, candidate_key=True)
        peer = limited_processor(base, wait)
        peer._handle = record

        with patch.object(CandidateKeyInboxAdapter, "claim", slow):
            assert await peer.process_with_recovery(delay_ms=2000) is None

        assert selected == [member_observed.event_id, other.event_id]
        assert wait.skips == 2
        assert not handled
        assert not peer._inbox.has_selection

        row = InboxDeliveryModel
        async with session.begin():
            rows = await session.execute(
                select(row.status, row.failure_count, row.next_attempt_at).where(
                    row.subscription == InboxSubscription.COMMAND
                )
            )
            assert rows.all() == [(MessageStatus.PENDING, 0, None)] * 2

        assert await peer.process_next() is MessageStatus.PROCESSED
        assert await peer.process_next() is MessageStatus.PROCESSED
        assert await peer.process_next() is None
        assert handled == selected
