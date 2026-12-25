import asyncio
from unittest.mock import patch
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.candidate import InboxCandidate
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.barrier_inbox import BarrierInboxAdapter, CandidateKeyInboxAdapter
from tests.factories.claim_limit import ClaimLimit, ClaimWait
from tests.factories.concurrent_search import compare_workers
from tests.factories.depth_search import PageQuery
from tests.factories.page_isolation import PageMode
from tests.factories.runner_probe import RunnerProbe


async def mixed_claims(
    scope: AsyncContainer,
    engine: AsyncEngine,
    template: GuildMemberObservedIntegrationEvent,
    *,
    groups: int,
    depth: int,
    blocked: int,
    writes: int,
    limit_ms: int,
    inject: bool,
) -> None:
    limits = {
        name: ClaimWait(mode=ClaimLimit.STATEMENT, limit_ms=limit_ms)
        for name in ("worker0", "worker1")
    }
    probe = RunnerProbe(mode=PageMode.COMMITTED, limits=limits)
    delayed: dict[str, UUID] = {}
    retried: UUID | None = None
    original_claim = CandidateKeyInboxAdapter.claim
    original_mark = BarrierInboxAdapter.mark_as_processed

    async def claim(
        adapter: CandidateKeyInboxAdapter, candidate: InboxCandidate
    ) -> BaseIntegrationEvent | None:
        result = await original_claim(adapter, candidate)
        task = asyncio.current_task()
        assert task is not None
        name = task.get_name()

        if inject and result is not None and name not in delayed:
            try:
                await adapter._session.execute(text("SELECT pg_sleep(1)"))
            except DBAPIError as error:
                if getattr(error.orig, "sqlstate", None) == "57014":
                    delayed[name] = result.event_id
                raise

            pytest.fail("The injected query exceeded the limit without timing out")

        return result

    async def mark_as_processed(
        adapter: BarrierInboxAdapter, event_id: UUID, *, subscription: InboxSubscription
    ) -> None:
        nonlocal retried
        await original_mark(adapter, event_id, subscription=subscription)

        if inject and retried is None:
            retried = event_id
            await adapter._session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

    with (
        patch.object(CandidateKeyInboxAdapter, "claim", claim),
        patch.object(BarrierInboxAdapter, "mark_as_processed", mark_as_processed),
    ):
        processed = await compare_workers(
            scope,
            engine,
            template,
            PageQuery.IDS,
            groups=groups,
            depth=depth,
            blocked=blocked,
            count=writes,
            probe=probe,
            accessible=True,
            drain=True,
        )

    if inject:
        assert delayed.keys() == limits.keys()
        assert all(wait.skips for wait in limits.values())
        assert set(delayed.values()) <= processed
        assert retried is not None and retried in processed
        assert probe.stages["mark_as_processed"] >= 1

    skips = sum(wait.skips for wait in limits.values())
    print(
        f"phase=mixed_claims depth={depth} blocked={blocked} limit_ms={limit_ms} "
        f"forced_timeouts={len(delayed)} forced_retries={int(retried is not None)} "
        f"skips={skips} skipped_polls={probe.skipped_polls} "
        f"processed={(groups - blocked) * depth + writes} pending_commands={blocked * depth}",
        flush=True,
    )
