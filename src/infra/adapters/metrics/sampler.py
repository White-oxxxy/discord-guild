import asyncio
import logging
from dataclasses import dataclass

from asyncpg import PostgresError
from sqlalchemy.exc import SQLAlchemyError

from src.infra.adapters.log.constants import LogType
from src.infra.adapters.metrics.backlog import BacklogMetrics, BacklogReader
from src.infra.adapters.metrics.settings import ExporterSettings

logger = logging.getLogger(__name__)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BacklogSampler:
    _reader: BacklogReader
    _metrics: BacklogMetrics
    _settings: ExporterSettings

    async def run(self) -> None:
        while True:
            await self.refresh()
            await asyncio.sleep(self._settings.backlog_interval_seconds)

    async def refresh(self) -> None:
        try:
            async with asyncio.timeout(self._settings.backlog_timeout_seconds):
                snapshot = await self._reader.read()

        except (SQLAlchemyError, PostgresError, OSError) as error:
            logger.exception(
                "Cannot refresh review queue metrics",
                extra={"log_type": LogType.DEV, "error_type": type(error).__name__},
            )
            return

        self._metrics.backlog = snapshot
