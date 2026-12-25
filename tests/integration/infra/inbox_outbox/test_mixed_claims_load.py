import os
from collections.abc import Iterator

import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.mixed_claims import mixed_claims
from tests.fixtures.sql_cluster import temporary_cluster


@pytest.fixture(scope="module")
def cockroach_url() -> Iterator[str]:
    with temporary_cluster() as cluster:
        yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


@pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Dedicated mixed Inbox workload"
)
@pytest.mark.parametrize("depth,blocked", [(1, 16), (34, 144)])
@pytest.mark.parametrize("inject", [False, True])
async def test_mixed_claims_load(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    depth: int,
    blocked: int,
    inject: bool,
) -> None:
    await mixed_claims(
        queue_request,
        migration_engine,
        member_observed,
        groups=160,
        depth=depth,
        blocked=blocked,
        writes=128,
        limit_ms=150,
        inject=inject,
    )
