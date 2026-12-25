from collections import Counter
from contextvars import ContextVar
from dataclasses import dataclass, field
from traceback import walk_tb

from sqlalchemy.exc import DBAPIError

from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
)

page_path = ContextVar("page_path", default="outside_search")

REASONS = (
    "ReadWithinUncertaintyIntervalError",
    "RETRY_WRITE_TOO_OLD",
    "RETRY_SERIALIZABLE",
    "RETRY_ASYNC_WRITE_FAILURE",
    "RETRY_COMMIT_DEADLINE_EXCEEDED",
    "ABORT_REASON_ABORTED_RECORD_FOUND",
    "ABORT_REASON_CLIENT_REJECT",
    "ABORT_REASON_PUSHER_ABORTED",
    "ABORT_REASON_ABORT_SPAN",
    "ABORT_REASON_NEW_LEASE_PREVENTS_TXN",
    "ABORT_REASON_TIMESTAMP_CACHE_REJECTED",
    "TransactionPushError",
    "TransactionAbortedError",
)


def retry_reason(error: Exception) -> str:
    cause = (
        error.__cause__
        if isinstance(error, TransactionalManagerCommitException)
        else error
    )
    if not isinstance(cause, DBAPIError):
        return "unknown"

    message = str(cause.orig)
    return next((reason for reason in REASONS if reason in message), "unknown")


def search_path(error: Exception) -> str:
    for frame, _ in walk_tb(error.__traceback__):
        if frame.f_code.co_name == "_search" and "direct" in frame.f_locals:
            return "after_first" if frame.f_locals["direct"] else "page_only"

    return "outside_search"


@dataclass(
    slots=True,
    kw_only=True,
)
class RetryDiagnostics:
    attempts: Counter[str] = field(default_factory=Counter)
    causes: Counter[str] = field(default_factory=Counter)

    def record(self, stage: str, error: Exception) -> None:
        key = f"{stage}/{search_path(error)}/{retry_reason(error)}"
        self.causes[key] += 1
