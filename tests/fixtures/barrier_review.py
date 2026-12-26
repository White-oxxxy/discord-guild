from dataclasses import replace
from functools import partial
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer

from src.infra.adapters.inbox_outbox.adapters.barrier_resolution import (
    SQLAlchemyBarrierResolutionAdapter,
)
from src.infra.adapters.inbox_outbox.ports.review import (
    BarrierResolution,
    BarrierReviewAuthorizer,
    BarrierReviewReader,
)
from src.infra.adapters.inbox_outbox.review.types import ConfirmBarrierReview
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from tests.factories.barrier_review import confirm_review, review_access
from tests.factories.barrier_setup import (
    admit_duplicate_checkpoint,
    admit_role_snapshot,
    admit_snapshot,
)
from tests.factories.observations import member_update


@pytest.fixture
async def legacy_snapshot_barrier(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> UUID:
    return await admit_role_snapshot(queue_request, role_observed)


@pytest.fixture
async def legacy_member_barrier(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> UUID:
    first = replace(
        member_observed,
        stream_position=1,
        joined_at=member_observed.observed_at,
        discord_profile=None,
        member_profile=None,
    )
    snapshot = replace(
        member_update(first),
        source="reconciliation",
        action="snapshot",
        delivery="import",
        sync_id=uuid4(),
        joined_at=first.joined_at,
        roles=first.roles,
    )

    return await admit_snapshot(queue_request, first, snapshot)


@pytest.fixture
async def duplicate_checkpoint_barrier(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> UUID:
    return await admit_duplicate_checkpoint(queue_request, coverage_changed)


@pytest.fixture
async def snapshot_confirmation(
    queue_request: AsyncContainer, legacy_snapshot_barrier: UUID
) -> ConfirmBarrierReview:
    reader = await queue_request.get(BarrierReviewReader)
    review = await reader.get(legacy_snapshot_barrier)
    assert review is not None

    return confirm_review(review)


@pytest.fixture
def review_operator_id() -> UUID:
    return uuid4()


@pytest.fixture
def review_authorizer(review_operator_id: UUID) -> AsyncMock:
    authorizer = AsyncMock(spec=BarrierReviewAuthorizer)
    authorizer.authorize.side_effect = partial(
        review_access, operator_id=review_operator_id
    )

    return authorizer


@pytest.fixture
async def trusted_resolution(
    queue_request: AsyncContainer,
    review_authorizer: AsyncMock,
) -> SQLAlchemyBarrierResolutionAdapter:
    adapter = await queue_request.get(BarrierResolution)
    assert isinstance(adapter, SQLAlchemyBarrierResolutionAdapter)

    return replace(adapter, _authorizer=review_authorizer)
