import os
from collections.abc import Iterator

import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.claim_contention import measure_claim
from tests.fixtures.sql_cluster import temporary_cluster


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated candidate key comparison"
)
@pytest.mark.parametrize("hold_ms", [100, 500, 1500, 11000])
@pytest.mark.parametrize("candidate_key", [False, True, True, False])
async def test_claim_contention(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    hold_ms: int,
    candidate_key: bool,
) -> None:
    trace = await measure_claim(
        queue_request,
        migration_engine,
        member_observed,
        hold_ms=hold_ms,
        candidate_key=candidate_key,
    )
    print(
        f"\nphase=contention key={int(candidate_key)} hold_ms={hold_ms} "
        f"elapsed_ms={trace.elapsed:.2f} polls={trace.polls} timeouts={trace.timeouts} "
        f"sql={trace.calls} lookups={trace.lookups} longest_ms={trace.longest:.2f} "
        f"stage={trace.stage}",
        flush=True,
    )
