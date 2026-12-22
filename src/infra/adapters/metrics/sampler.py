import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from asyncpg import PostgresError
from sqlalchemy.exc import SQLAlchemyError

from src.infra.adapters.log.constants import LogType
from src.infra.adapters.metrics.backlog import BacklogMetrics, BacklogReader
from src.infra.adapters.metrics.inbox_backlog import InboxBacklogReader
from src.infra.adapters.metrics.settings import ExporterSettings
from src.infra.db.availability import DatabaseFailureClassifier

logger = logging.getLogger(__name__)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BacklogSampler:
    _reader: BacklogReader
    _inbox: InboxBacklogReader
    _metrics: BacklogMetrics
    _settings: ExporterSettings

    async def run(self) -> None:
        while True:
            await self.refresh()
            await asyncio.sleep(self._settings.backlog_interval_seconds)

    async def refresh(self) -> None:
        review = await self._read("review", self._reader.read)

        if review is not None:
            self._metrics.backlog = review

        inbox = await self._read("inbox", self._inbox.read)

        if inbox is not None:
            self._metrics.inbox = inbox

    async def _read[T](self, name: str, read: Callable[[], Awaitable[T]]) -> T | None:
        try:
            async with asyncio.timeout(self._settings.backlog_timeout_seconds):
                return await read()

        except (SQLAlchemyError, PostgresError, OSError) as error:
            logger.exception(
                "Cannot refresh queue metrics",
                extra={
                    "log_type": LogType.DEV,
                    "operation": f"{name}.backlog",
                    "error_type": type(error).__name__,
                    "error_code": DatabaseFailureClassifier.classify(error).value,
                },
            )
            return None
