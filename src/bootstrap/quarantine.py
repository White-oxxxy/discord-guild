import asyncio
import logging
from functools import partial

from asyncpg import PostgresError
from dishka import AsyncContainer
from sqlalchemy.exc import SQLAlchemyError

from src.infra.adapters.inbox_outbox.ports.quarantine import QuarantineReader
from src.infra.adapters.inbox_outbox.processors.quarantine import QuarantineProcessor
from src.infra.adapters.inbox_outbox.quarantine import QuarantineCursor
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.message_broker.routing import KafkaRoutingError
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.adapters.message_broker.topology import KafkaMetadataAdapter, KafkaRoutes
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.exception import InfraException

logger = logging.getLogger(__name__)


async def run_quarantine(app: AsyncContainer, stop: asyncio.Event) -> None:
    settings = await app.get(KafkaSettings)
    routes = await app.get(KafkaRoutes)
    metadata = await app.get(KafkaMetadataAdapter)
    reader = await app.get(QuarantineReader)
    retry = await app.get(TransactionRetry)

    loop = asyncio.get_running_loop()
    refresh_at = 0.0
    cursor: QuarantineCursor | None = None

    while not stop.is_set():
        candidate = None

        try:
            candidate = await retry.run(partial(reader.read_next, cursor=cursor))

            if stop.is_set():
                return

            if candidate is not None:
                if loop.time() >= refresh_at:
                    await routes.verify(metadata)
                    refresh_at = loop.time() + settings.metadata_refresh_ms / 1000

                    if stop.is_set():
                        return

                cursor = candidate.cursor

                async with app() as request:
                    processor = await request.get(QuarantineProcessor)
                    await processor.process(candidate.entry)

                continue

            cursor = None
            delay = settings.quarantine.poll_interval_seconds

        except (
            InfraException,
            KafkaRoutingError,
            SQLAlchemyError,
            PostgresError,
            OSError,
        ) as error:
            logger.exception(
                "Quarantine retry interrupted",
                exc_info=False,
                extra={
                    "log_type": LogType.DEV,
                    "quarantine_id": candidate.entry.id if candidate else None,
                    "error_type": type(error).__name__,
                },
            )
            delay = settings.error_interval_ms / 1000

        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
        except TimeoutError:
            continue
