from dataclasses import replace
from unittest.mock import Mock

import pytest

from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.projections.control.exception import (
    InvalidProjectionCursorException,
    InvalidProjectionLimitException,
)
from src.infra.projections.control.recovery import ProjectionTargetRecovery
from src.infra.projections.control.types import (
    MEMBER_HISTORY_GROUP,
    ProjectionRecoveryCursor,
)


@pytest.mark.parametrize("limit", [0, -1, True])
async def test_invalid_page_size_does_not_open_a_transaction(limit: int) -> None:
    sessions = Mock()
    recovery = ProjectionTargetRecovery(_sessions=sessions, _retry=TransactionRetry())

    with pytest.raises(InvalidProjectionLimitException):
        await recovery.process_page(MEMBER_HISTORY_GROUP, limit=limit)

    sessions.begin.assert_not_called()


@pytest.mark.parametrize(
    ("generation", "after", "through"),
    [(2, "11", "12"), (1, "", "12"), (1, "11", "11"), (1, "12", "11")],
)
async def test_invalid_recovery_cursor_is_rejected_before_io(
    generation: int, after: str, through: str
) -> None:
    sessions = Mock()
    recovery = ProjectionTargetRecovery(_sessions=sessions, _retry=TransactionRetry())
    cursor = ProjectionRecoveryCursor(
        group=replace(MEMBER_HISTORY_GROUP, generation=generation),
        after=after,
        through=through,
    )

    with pytest.raises(InvalidProjectionCursorException):
        await recovery.process_page(MEMBER_HISTORY_GROUP, limit=16, cursor=cursor)

    sessions.begin.assert_not_called()
