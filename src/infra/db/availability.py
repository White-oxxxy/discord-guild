from errno import EHOSTUNREACH, ENETDOWN, ENETUNREACH, ETIMEDOUT
from socket import gaierror

from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
)


def is_database_unavailable(error: Exception) -> bool:
    cause = (
        error.__cause__
        if isinstance(error, TransactionalManagerCommitException)
        else error
    )

    if isinstance(cause, DBAPIError):
        if cause.connection_invalidated:
            return True

        cause = cause.orig

    if isinstance(cause, (ConnectionError, gaierror, TimeoutError, PoolTimeoutError)):
        return True

    if isinstance(cause, OSError):
        return cause.errno in {EHOSTUNREACH, ENETDOWN, ENETUNREACH, ETIMEDOUT}

    state = getattr(cause, "sqlstate", None)

    return isinstance(state, str) and (
        state.startswith("08") or state in {"57P01", "57P02", "57P03", "53300"}
    )
