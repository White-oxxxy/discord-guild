import logging
from asyncio import CancelledError
from time import perf_counter_ns
from types import TracebackType
from typing import override
from uuid import UUID

from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext


class HandlerLogContext(LogContext):
    def __init__(
        self,
        *,
        logger: logging.Logger,
        handler_name: str,
        operation: str,
        **identifiers: str | UUID | None,
    ) -> None:
        super().__init__(
            handler_name=handler_name,
            operation=operation,
            **identifiers,
        )
        self._logger = logger
        self.unchanged = False

    @override
    def __enter__(self) -> None:
        super().__enter__()
        self._started_at = perf_counter_ns()

    @override
    def __exit__(
        self,
        error_type: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            outcome = "unchanged" if self.unchanged else "completed"
            if isinstance(error, CancelledError):
                outcome = "cancelled"
            elif error is not None:
                outcome = "failed"

            self._logger.info(
                msg="Application handler invoked",
                extra={
                    **self._fields,
                    "log_type": LogType.ANALYTIC,
                    "outcome": outcome,
                    "duration_ms": (perf_counter_ns() - self._started_at) / 1_000_000,
                    "error_type": error_type.__name__ if error_type else None,
                },
            )

        finally:
            super().__exit__(error_type, error, traceback)
