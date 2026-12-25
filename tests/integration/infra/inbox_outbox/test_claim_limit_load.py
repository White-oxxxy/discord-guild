import os
from collections.abc import Iterator

import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.claim_contention import measure_claim
from tests.factories.claim_limit import ClaimLimit
from tests.fixtures.sql_cluster import temporary_cluster


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated claim timeout comparison"
)
@pytest.mark.parametrize("hold_ms", [100, 500, 1500, 11000])
@pytest.mark.parametrize("limit", [*ClaimLimit, *reversed(list(ClaimLimit))])
async def test_claim_limit(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    hold_ms: int,
    limit: ClaimLimit,
) -> None:
    trace = await measure_claim(
        queue_request,
        migration_engine,
        member_observed,
        hold_ms=hold_ms,
        candidate_key=True,
        limit=limit,
    )
    print(
        f"\nphase=claim_limit mode={limit.value} hold_ms={hold_ms} "
        f"elapsed_ms={trace.elapsed:.2f} polls={trace.polls} timeouts={trace.timeouts} "
        f"skips={trace.wait.skips} before_release={int(trace.before_release)} "
        f"connects={trace.connects} invalidations={trace.invalidations} "
        f"sql={trace.calls} longest_ms={trace.longest:.2f} "
        f"stage={trace.stage}",
        flush=True,
    )
