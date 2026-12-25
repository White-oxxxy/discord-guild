import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.concurrent_search import compare_workers
from tests.factories.depth_search import PageQuery


@pytest.mark.migrated_queue
@pytest.mark.parametrize("query", [PageQuery.IDS, PageQuery.SEMI])
async def test_concurrent_search(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    query: PageQuery,
) -> None:
    await compare_workers(
        queue_request,
        migration_engine,
        member_observed,
        query,
        groups=20,
        depth=2,
        blocked=2,
        count=16,
    )
