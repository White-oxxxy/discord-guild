from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
)
from tests.factories.page_search import page_search
from tests.factories.retry_diagnostics import retry_reason
from tests.factories.runner_probe import RunnerProbe


@pytest.mark.parametrize("stage", ["exists", "select"])
async def test_page_conflict_reports_only_stage_and_category(stage: str) -> None:
    session = AsyncMock(spec=AsyncSession)
    session.scalar.return_value = True
    error = DBAPIError(
        "SELECT RETRY_WRITE_TOO_OLD",
        {"key": "private"},
        Exception("ReadWithinUncertaintyIntervalError private"),
        False,
    )
    operation = session.scalar if stage == "exists" else session.execute
    operation.side_effect = error
    probe = RunnerProbe()

    with (
        page_search("preflight", diagnostics=probe.diagnostics),
        pytest.raises(DBAPIError) as raised,
    ):
        await SQLAlchemyInboxCandidateReader(session).read_page(
            subscription=InboxSubscription.COMMAND, blocked=None, cursor=None, size=16
        )

    probe.conflict("worker0", raised.value)
    assert probe.stages == {stage: 1}
    assert probe.diagnostics.causes == {
        f"{stage}/outside_search/ReadWithinUncertaintyIntervalError": 1
    }
    assert probe.diagnostics.attempts["exists"] == 1
    assert probe.diagnostics.attempts["select"] == int(stage == "select")


def test_unknown_retry_does_not_expose_sql_or_parameters() -> None:
    error = DBAPIError(
        "SELECT RETRY_SERIALIZABLE",
        ("RETRY_WRITE_TOO_OLD",),
        Exception("private"),
        False,
    )
    assert retry_reason(error) == "unknown"


def test_commit_retry_uses_driver_category() -> None:
    cause = DBAPIError(
        None, None, Exception("TransactionRetryError: RETRY_SERIALIZABLE"), False
    )
    with pytest.raises(TransactionalManagerCommitException) as raised:
        raise TransactionalManagerCommitException() from cause

    assert retry_reason(raised.value) == "RETRY_SERIALIZABLE"
