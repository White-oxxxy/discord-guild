from unittest.mock import AsyncMock

import pytest

from src.infra.projections.control.checkpoints import ProjectionCheckpoints
from src.infra.projections.control.exception import (
    InvalidProjectionLimitException,
    InvalidProjectionPositionException,
)
from src.infra.projections.control.targets import ProjectionTargets
from src.infra.projections.control.types import (
    MEMBER_HISTORY_GROUP,
    ProjectionCheckpoint,
)


@pytest.mark.parametrize("position", [False, True, 0, -1, 2**64])
async def test_invalid_target_never_reaches_database(position: int) -> None:
    session = AsyncMock()
    targets = ProjectionTargets(_session=session)

    with pytest.raises(InvalidProjectionPositionException):
        await targets.mark(MEMBER_HISTORY_GROUP, "11", position=position)

    session.execute.assert_not_awaited()


@pytest.mark.parametrize("limit", [True, 0, -1])
async def test_key_page_requires_a_positive_limit(limit: int) -> None:
    session = AsyncMock()
    targets = ProjectionTargets(_session=session)

    with pytest.raises(InvalidProjectionLimitException):
        await targets.keys(MEMBER_HISTORY_GROUP, limit=limit)

    session.scalars.assert_not_awaited()


@pytest.mark.parametrize(
    ("applied", "target", "through"),
    [(1, 4, 1), (2, 4, 1), (1, 4, 5), (1, None, 2), (0, 4, True)],
)
async def test_advance_stays_inside_claimed_range(
    applied: int, target: int | None, through: int
) -> None:
    session = AsyncMock()
    checkpoints = ProjectionCheckpoints(_session=session)
    expected = ProjectionCheckpoint(
        group=MEMBER_HISTORY_GROUP,
        sequence_key="11",
        applied_position=applied,
        target_position=target,
    )

    with pytest.raises(InvalidProjectionPositionException):
        await checkpoints.advance(expected, through=through)

    session.scalar.assert_not_awaited()
