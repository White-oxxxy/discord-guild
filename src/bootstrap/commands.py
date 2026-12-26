import asyncio
import logging
import signal
from dataclasses import dataclass

from dishka import AsyncContainer

from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.message import InboxScanOutcome
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.main import configure_logging

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class InboxRunner:
    app: AsyncContainer
    settings: InboxSettings

    async def run(self, stop: asyncio.Event) -> None:
        async with asyncio.TaskGroup() as group:
            listeners = [
                group.create_task(
                    self._listen(ResilientInboxProcessor[InboxProcessor], stop)
                ),
                group.create_task(
                    self._listen(ResilientInboxProcessor[EvidenceInboxProcessor], stop)
                ),
            ]

            await stop.wait()

            _, pending = await asyncio.wait(
                listeners, timeout=self.settings.shutdown_timeout_seconds
            )

            for task in pending:
                task.cancel()

    async def _listen[T: InboxProcessor](
        self, processor: type[ResilientInboxProcessor[T]], stop: asyncio.Event
    ) -> None:
        while not stop.is_set():
            try:
                async with self.app() as request:
                    handler = await request.get(processor)

                    if stop.is_set():
                        return

                    result = await handler.process_next(
                        delay_ms=self.settings.error_interval_ms
                    )

                if isinstance(result, CircuitBreakerSkipped):
                    delay = result.retry_after_seconds
                elif isinstance(result, InboxScanOutcome):
                    delay = self.settings.candidate_retry_interval_ms / 1000
                elif result is None:
                    delay = self.settings.idle_interval_ms / 1000
                else:
                    continue

            except Exception:
                logger.exception(
                    "Inbox processing failed",
                    extra={"log_type": LogType.DEV, "handler_name": str(processor)},
                )
                delay = self.settings.error_interval_ms / 1000

            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
            except TimeoutError:
                continue


async def main() -> None:
    async with create_container(process="commands") as app:
        configure_logging(await app.get(LoggingConfig))
        await app.get(InboxSelectors)
        runner = InboxRunner(app=app, settings=await app.get(InboxSettings))
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()

        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)

        try:
            await runner.run(stop)
        finally:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.remove_signal_handler(sig)


if __name__ == "__main__":
    asyncio.run(main())
