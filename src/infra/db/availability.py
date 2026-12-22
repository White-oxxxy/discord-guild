from enum import StrEnum
from errno import EHOSTUNREACH, ENETDOWN, ENETUNREACH, ETIMEDOUT
from socket import gaierror

from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
)
from src.infra.db.exception import DatabaseConnectionTimeoutException


class DatabaseFailure(StrEnum):
    UNAVAILABLE = "unavailable"
    POOL_EXHAUSTED = "pool_exhausted"
    QUERY_TIMEOUT = "query_timeout"
    SERIALIZATION_CONFLICT = "serialization_conflict"
    AMBIGUOUS_RESULT = "ambiguous_result"
    UNKNOWN = "unknown"


class DatabaseFailureClassifier:
    @staticmethod
    def classify(error: Exception) -> DatabaseFailure:
        cause = (
            error.__cause__
            if isinstance(error, TransactionalManagerCommitException)
            else error
        )

        if isinstance(cause, DBAPIError):
            if cause.connection_invalidated:
                return DatabaseFailure.UNAVAILABLE

            cause = cause.orig

        if isinstance(cause, PoolTimeoutError):
            return DatabaseFailure.POOL_EXHAUSTED

        if isinstance(
            cause, (DatabaseConnectionTimeoutException, ConnectionError, gaierror)
        ):
            return DatabaseFailure.UNAVAILABLE

        if isinstance(cause, OSError) and cause.errno in {
            EHOSTUNREACH,
            ENETDOWN,
            ENETUNREACH,
            ETIMEDOUT,
        }:
            return DatabaseFailure.UNAVAILABLE

        if isinstance(cause, TimeoutError):
            return DatabaseFailure.QUERY_TIMEOUT

        state = getattr(cause, "sqlstate", None)

        if state == "40001":
            return DatabaseFailure.SERIALIZATION_CONFLICT

        if state == "40003":
            return DatabaseFailure.AMBIGUOUS_RESULT

        if isinstance(state, str) and (
            state.startswith("08") or state in {"57P01", "57P02", "57P03", "53300"}
        ):
            return DatabaseFailure.UNAVAILABLE

        return DatabaseFailure.UNKNOWN


def is_database_unavailable(error: Exception) -> bool:
    return DatabaseFailureClassifier.classify(error) is DatabaseFailure.UNAVAILABLE
