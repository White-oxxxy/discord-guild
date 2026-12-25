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
from tests.factories.page_isolation import PageMode
from tests.factories.runner_probe import RunnerProbe
from tests.fixtures.sql_cluster import temporary_cluster


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated page isolation comparison"
)
@pytest.mark.parametrize("depth,blocked", [(1, 1), (34, 144)])
@pytest.mark.parametrize("query", [PageQuery.IDS, PageQuery.SEMI])
@pytest.mark.parametrize("mode", [*PageMode, *reversed(list(PageMode))])
async def test_page_isolation_load(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    query: PageQuery,
    depth: int,
    blocked: int,
    mode: PageMode,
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
        probe=RunnerProbe(mode=mode),
        accessible=True,
    )
