import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from dataclasses import dataclass, field
from random import uniform
from weakref import WeakValueDictionary

from sqlalchemy.exc import DBAPIError

from src.infra.adapters.log.constants import LogType
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
)
from src.infra.db.availability import DatabaseFailure, DatabaseFailureClassifier
from src.infra.db.settings import TransactionRetrySettings

logger = logging.getLogger(__name__)


def is_serialization_conflict(error: Exception) -> bool:
    return (
        DatabaseFailureClassifier.classify(error)
        is DatabaseFailure.SERIALIZATION_CONFLICT
    )


@dataclass(
    frozen=True,
    slots=True,
)
class TransactionRetry:
    _settings: TransactionRetrySettings = field(
        default_factory=TransactionRetrySettings
    )

    _partitions: WeakValueDictionary[tuple[str, str], asyncio.Lock] = field(
        default_factory=WeakValueDictionary, init=False, repr=False, compare=False
    )

    async def run[T](
        self,
        operation: Callable[[], Awaitable[T]],
        *,
        partition: tuple[str, str] | None = None,
    ) -> T:
        gate = (
            self._partitions.setdefault(partition, asyncio.Lock())
            if partition is not None
            else nullcontext()
        )
        settings = self._settings
        delay_ms = settings.initial_delay_ms
        attempt = 1

        while True:
            try:
                async with gate:
                    return await operation()

            except (DBAPIError, TransactionalManagerCommitException) as err:
                if not is_serialization_conflict(err):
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
