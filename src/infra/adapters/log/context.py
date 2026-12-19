from types import TracebackType

from structlog.contextvars import bind_contextvars, reset_contextvars


class LogContext:
    def __init__(self, **fields: object) -> None:
        self._fields = fields

    def __enter__(self) -> None:
        self._tokens = bind_contextvars(**self._fields)

    def __exit__(
        self,
        error_type: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        reset_contextvars(**self._tokens)
