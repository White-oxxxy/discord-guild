from errno import ENETUNREACH
from unittest.mock import Mock

import pytest
from asyncpg import ConnectionDoesNotExistError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from src.domain.event_store.exception import OptimisticLockException
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerFlushException,
)
from src.infra.db.availability import (
    DatabaseFailure,
    DatabaseFailureClassifier,
    is_database_unavailable,
)


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError(),
        ConnectionResetError(),
        ConnectionDoesNotExistError(),
        OSError(ENETUNREACH, "offline"),
        DBAPIError(None, None, Exception(), connection_invalidated=True),
        DBAPIError(None, None, Mock(sqlstate="08006")),
        DBAPIError(None, None, Mock(sqlstate="57P03")),
        DBAPIError(None, None, Mock(sqlstate="53300")),
    ],
)
def test_database_unavailable(error: Exception) -> None:
    assert is_database_unavailable(error)


@pytest.mark.parametrize("state", ["40001", "40003", "23505", "57014", "28P01"])
def test_query_errors_do_not_open_circuit(state: str) -> None:
    assert not is_database_unavailable(DBAPIError(None, None, Mock(sqlstate=state)))


@pytest.mark.parametrize("unavailable", [False, True])
def test_flush_preserves_driver_failure(unavailable: bool) -> None:
    cause = DBAPIError(None, None, Mock(sqlstate="08006" if unavailable else "40001"))

    with pytest.raises(TransactionalManagerFlushException) as raised:
        raise TransactionalManagerFlushException() from cause

    assert is_database_unavailable(raised.value) is unavailable


def test_domain_conflict_does_not_open_circuit() -> None:
    assert not is_database_unavailable(OptimisticLockException())


@pytest.mark.parametrize(
    ("error", "failure"),
    [
        (PoolTimeoutError(), DatabaseFailure.POOL_EXHAUSTED),
        (TimeoutError(), DatabaseFailure.QUERY_TIMEOUT),
        (
            DBAPIError(None, None, Mock(sqlstate="40001")),
            DatabaseFailure.SERIALIZATION_CONFLICT,
        ),
        (
            DBAPIError(None, None, Mock(sqlstate="40003")),
            DatabaseFailure.AMBIGUOUS_RESULT,
        ),
        (RuntimeError(), DatabaseFailure.UNKNOWN),
    ],
)
def test_local_failure_does_not_open_circuit(
    error: Exception, failure: DatabaseFailure
) -> None:
    assert DatabaseFailureClassifier.classify(error) is failure
    assert not is_database_unavailable(error)
