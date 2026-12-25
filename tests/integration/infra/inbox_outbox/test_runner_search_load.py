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
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated concurrent comparison"
)
@pytest.mark.parametrize(
    "depth,blocked,accessible,workers,query",
    [
        (depth, blocked, accessible, workers, query)
        for depth, blocked, accessible, workers in (
            (1, 1, False, 1),
            (1, 1, False, 2),
            (34, 1, False, 2),
            (34, 144, False, 2),
            (34, 144, True, 2),
        )
        for query in (PageQuery.IDS, PageQuery.SEMI, PageQuery.SEMI, PageQuery.IDS)
    ],
)
async def test_runner_search(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    query: PageQuery,
    depth: int,
    blocked: int,
    accessible: bool,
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
        accessible=accessible,
    )
