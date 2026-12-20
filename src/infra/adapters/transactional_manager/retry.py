import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from random import uniform

from sqlalchemy.exc import DBAPIError

from src.infra.adapters.log.constants import LogType
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
)
from src.infra.db.settings import TransactionRetrySettings

logger = logging.getLogger(__name__)


@dataclass(
    frozen=True,
    slots=True,
)
class TransactionRetry:
    _settings: TransactionRetrySettings = field(
        default_factory=TransactionRetrySettings
    )

    async def run[T](self, operation: Callable[[], Awaitable[T]]) -> T:
        settings = self._settings
        delay_ms = settings.initial_delay_ms
        attempt = 1

        while True:
            try:
                return await operation()

            except (DBAPIError, TransactionalManagerCommitException) as err:
                error = err if isinstance(err, DBAPIError) else err.__cause__

                if (
                    not isinstance(error, DBAPIError)
                    or getattr(error.orig, "sqlstate", None) != "40001"
                ):
                    raise

                if attempt >= settings.max_attempts:
                    logger.error(
                        msg="Transaction retry limit reached",
                        extra={
                            "attempt": attempt,
                            "sqlstate": "40001",
                            "log_type": LogType.DEV,
                        },
                    )
                    raise

            wait_ms = uniform(0, delay_ms)
            attempt += 1

            logger.warning(
                msg="Retrying transaction after serialization conflict",
                extra={
                    "attempt": attempt,
                    "delay_ms": wait_ms,
                    "sqlstate": "40001",
                    "log_type": LogType.DEV,
                },
            )

            await asyncio.sleep(wait_ms / 1000)
            delay_ms = min(delay_ms * 2, settings.max_delay_ms)
