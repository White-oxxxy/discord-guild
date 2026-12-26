import asyncio
import logging
import signal
from dataclasses import dataclass
from functools import partial

from asyncpg import PostgresError
from dishka import AsyncContainer
from sqlalchemy.exc import SQLAlchemyError

from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.exception import AppException
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.message import InboxScanOutcome
from src.infra.adapters.inbox_outbox.processors.barriers import (
    BarrierReconciler,
    BarrierSignal,
)
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import (
    InboxCircuitBreaker,
    ResilientInboxProcessor,
)
from src.infra.adapters.inbox_outbox.quarantine import BarrierCursor
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.main import configure_logging
from src.infra.exception import InfraException

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class InboxRunner:
    app: AsyncContainer
    settings: InboxSettings

    async def run(self, stop: asyncio.Event) -> None:
        ready = await self.app.get(BarrierSignal)

        async with asyncio.TaskGroup() as group:
            listeners = [
                group.create_task(
                    self._listen(ResilientInboxProcessor[InboxProcessor], stop)
                ),
                group.create_task(
                    self._listen(ResilientInboxProcessor[EvidenceInboxProcessor], stop)
                ),
                group.create_task(self._reconcile(ready, stop)),
            ]

            await stop.wait()
            ready.set()

            _, pending = await asyncio.wait(
                listeners, timeout=self.settings.shutdown_timeout_seconds
            )

            for task in pending:
                task.cancel()

        ready.clear()

    async def _reconcile(self, ready: BarrierSignal, stop: asyncio.Event) -> None:
        breaker = await self.app.get(InboxCircuitBreaker)
        settings = self.settings.barriers
        minimum = settings.min_interval_ms / 1000
        cursor: BarrierCursor | None = None

        while not stop.is_set():
            if cursor is None:
                ready.clear()

            try:
                async with self.app() as request:
                    handler = await request.get(BarrierReconciler)

                    if stop.is_set():
                        return

                    result = await breaker.run(
                        partial(
                            handler.process_page,
                            cursor=cursor,
                            size=settings.page_size,
                            stop=stop,
                        )
                    )

            except (InfraException, SQLAlchemyError, PostgresError, OSError) as error:
                logger.exception(
                    "Inbox barrier reconciliation failed",
                    exc_info=False,
                    extra={"log_type": LogType.DEV, "error_type": type(error).__name__},
                )
                await self._wait(
                    stop, max(minimum, self.settings.error_interval_ms / 1000)
                )
                continue

            if isinstance(result, CircuitBreakerSkipped):
                await self._wait(stop, max(minimum, result.retry_after_seconds))
                continue

            cursor = result

            if cursor is None:
                await self._wait(stop, minimum)

                if not stop.is_set() and not ready.is_set():
                    await self._wait(ready, settings.interval_seconds - minimum)

    @staticmethod
    async def _wait(event: asyncio.Event, delay: float) -> None:
        try:
            async with asyncio.timeout(delay):
                await event.wait()

        except TimeoutError:
            return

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

            except (AppException, SQLAlchemyError, PostgresError, OSError) as error:
                logger.exception(
                    "Inbox processing failed",
                    exc_info=False,
                    extra={
                        "log_type": LogType.DEV,
                        "handler_name": str(processor),
                        "error_type": type(error).__name__,
                    },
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
