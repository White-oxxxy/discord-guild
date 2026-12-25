from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.settings import TransactionRetrySettings
from tests.factories.barrier_inbox import BarrierInboxAdapter
from tests.factories.concurrent_search import compare_workers
from tests.factories.depth_search import PageQuery
from tests.factories.runner_probe import RunnerProbe


@pytest.mark.migrated_queue
async def test_runner_recovers_after_retry_limit(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    probe = RunnerProbe(workers=1)
    limit = TransactionRetrySettings().max_attempts
    attempted: list[UUID] = []
    mark = BarrierInboxAdapter.mark_as_processed

    async def mark_as_processed(
        adapter: BarrierInboxAdapter, event_id: UUID, *, subscription: InboxSubscription
    ) -> None:
        await mark(adapter, event_id, subscription=subscription)
        attempted.append(event_id)
        if len(attempted) <= limit:
            await adapter._session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

    monkeypatch.setattr(BarrierInboxAdapter, "mark_as_processed", mark_as_processed)
    await compare_workers(
        queue_request,
        migration_engine,
        member_observed,
        PageQuery.SEMI,
        groups=2,
        depth=1,
        blocked=1,
        count=1,
        probe=probe,
    )
    assert len(attempted) == limit + 1
    assert len(set(attempted)) == 1
    assert len(probe.recoveries) == 1
    assert probe.stages == {"mark_as_processed": limit}
    assert probe.overlaps == 0


@pytest.mark.migrated_queue
@pytest.mark.parametrize(
    "workers,writer", [(1, False), (2, False), (1, True), (2, True)]
)
@pytest.mark.parametrize("query", [PageQuery.IDS, PageQuery.SEMI])
async def test_runner_concurrent_claims(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    query: PageQuery,
    workers: int,
    writer: bool,
) -> None:
    probe = RunnerProbe(workers=workers)
    await compare_workers(
        queue_request,
        migration_engine,
        member_observed,
        query,
        groups=20,
        depth=4,
        blocked=16,
        count=16,
        writer=writer,
        probe=probe,
        accessible=True,
    )

    if workers == 1:
        assert probe.overlaps == 0
