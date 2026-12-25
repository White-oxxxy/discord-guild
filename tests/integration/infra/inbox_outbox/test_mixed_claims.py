import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from tests.factories.mixed_claims import mixed_claims


@pytest.mark.migrated_queue
async def test_workers_drain_after_claim_timeouts_and_retry(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await mixed_claims(
        queue_request,
        migration_engine,
        member_observed,
        groups=20,
        depth=2,
        blocked=12,
        writes=16,
        limit_ms=500,
        inject=True,
    )
