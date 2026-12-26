import asyncio
import logging
import signal
from typing import Literal

from asyncpg import PostgresError
from dishka import AsyncContainer
from sqlalchemy.exc import SQLAlchemyError

from src.bootstrap.consumer import start_consumer
from src.bootstrap.ioc.container import create_container
from src.bootstrap.quarantine import run_quarantine
from src.infra.adapters.inbox_outbox.processors.outbox import OutboxProcessor
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.main import configure_logging
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.port import MessageBroker
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.adapters.message_broker.topology import KafkaMetadataAdapter, KafkaRoutes
from src.infra.exception import InfraException

logger = logging.getLogger(__name__)


async def run_outbox(app: AsyncContainer, stop: asyncio.Event) -> None:
    settings = await app.get(KafkaSettings)

    routes = await app.get(KafkaRoutes)
    metadata = await app.get(KafkaMetadataAdapter)
    await app.get(MessageBroker)
    loop = asyncio.get_running_loop()
    refresh_at = loop.time() + settings.metadata_refresh_ms / 1000

    while not stop.is_set():
        try:
            if loop.time() >= refresh_at:
                await routes.verify(metadata)
                refresh_at = loop.time() + settings.metadata_refresh_ms / 1000

            async with app() as request:
                processor = await request.get(OutboxProcessor)
                result = await processor.process_next()

            if result is not None:
                continue

            delay = settings.idle_interval_ms

        except KafkaTopologyMismatchException:
            raise

        except (InfraException, SQLAlchemyError, PostgresError, OSError) as error:
            refresh_at = 0
            logger.exception(
                "Outbox publication failed",
                exc_info=False,
                extra={"log_type": LogType.DEV, "error_type": type(error).__name__},
            )
            delay = settings.error_interval_ms

        try:
            await asyncio.wait_for(stop.wait(), timeout=delay / 1000)
        except TimeoutError:
            continue


async def main(process: Literal["consumer", "outbox"]) -> None:
    async with create_container(process=process) as app:
        configure_logging(await app.get(LoggingConfig))
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()

        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)

        try:
            if process == "consumer":
                await start_consumer(app)
                await run_quarantine(app, stop)
            else:
                await run_outbox(app, stop)
        finally:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.remove_signal_handler(sig)


if __name__ == "__main__":
    from argparse import ArgumentParser

    parser = ArgumentParser()
    parser.add_argument("process", choices=("consumer", "outbox"))
    asyncio.run(main(parser.parse_args().process))
