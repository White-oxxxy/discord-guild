import os
from collections.abc import Iterator

import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.concurrent_search import compare_workers
from tests.factories.depth_search import PageQuery
from tests.factories.runner_probe import RunnerProbe
from tests.fixtures.sql_cluster import temporary_cluster


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated retry comparison"
)
@pytest.mark.parametrize(
    "depth,blocked,workers",
    [(1, 1, 1), (1, 1, 2), (34, 144, 1), (34, 144, 2)],
)
@pytest.mark.parametrize(
    "query,writer",
    [
        (PageQuery.IDS, False),
        (PageQuery.SEMI, True),
        (PageQuery.SEMI, False),
        (PageQuery.IDS, True),
        (PageQuery.IDS, True),
        (PageQuery.SEMI, False),
        (PageQuery.SEMI, True),
        (PageQuery.IDS, False),
    ],
)
async def test_search_conflicts(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    query: PageQuery,
    depth: int,
    blocked: int,
    writer: bool,
    workers: int,
) -> None:
    await compare_workers(
        queue_request,
        migration_engine,
        member_observed,
        query,
        groups=160,
        depth=depth,
        blocked=blocked,
        count=128,
        probe=RunnerProbe(workers=workers),
        accessible=True,
        writer=writer,
    )
