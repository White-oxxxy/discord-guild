from unittest.mock import MagicMock

import pytest
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from structlog.contextvars import get_contextvars

from src.infra.adapters.log.context import LogContext
from src.infra.adapters.transactional_manager.adapter import (
    SQLAlchemyTransactionalManagerAdapter,
)
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
    TransactionalManagerException,
    TransactionalManagerFlushException,
    TransactionalManagerIntegrityError,
)


async def test_transaction_log_context() -> None:
    session = MagicMock(spec=AsyncSession)
    manager = SQLAlchemyTransactionalManagerAdapter(session)
    calls: list[dict[str, object]] = []

    async def capture() -> None:
        calls.append(get_contextvars())

    session.flush.side_effect = capture
    session.commit.side_effect = capture

    with LogContext(request_id="request"):
        await manager.flush()
        await manager.commit()

        assert get_contextvars() == {"request_id": "request"}

    assert calls == [
        {"operation": "transaction.flush", "request_id": "request"},
        {"operation": "transaction.commit", "request_id": "request"},
    ]
    assert not get_contextvars()


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            IntegrityError(None, None, ValueError("duplicate key")),
            TransactionalManagerIntegrityError,
        ),
        (SQLAlchemyError(), TransactionalManagerFlushException),
    ],
)
async def test_flush_error(
    error: SQLAlchemyError,
    expected: type[TransactionalManagerException],
) -> None:
    session = MagicMock(spec=AsyncSession)
    session.flush.side_effect = error
    manager = SQLAlchemyTransactionalManagerAdapter(session)

    with pytest.raises(expected) as raised:
        await manager.flush()

    assert raised.value.__cause__ is error
    assert "operation" not in get_contextvars()


async def test_commit_error() -> None:
    session = MagicMock(spec=AsyncSession)
    error = SQLAlchemyError()
    session.commit.side_effect = error
    manager = SQLAlchemyTransactionalManagerAdapter(session)

    with pytest.raises(TransactionalManagerCommitException) as raised:
        await manager.commit()

    assert raised.value.__cause__ is error
    assert "operation" not in get_contextvars()
