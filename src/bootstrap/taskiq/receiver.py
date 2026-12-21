import asyncio
from typing import override

from dishka import AsyncContainer
from taskiq import AckableMessage
from taskiq.receiver import Receiver

from src.infra.adapters.taskiq.settings import WorkerSettings
from src.presentation.taskiq.batch import WorkerShutdown


class ReviewReceiver(Receiver):
    @override
    async def listen(self, finish_event: asyncio.Event) -> None:
        app: AsyncContainer = self.broker.state.container
        settings = await app.get(WorkerSettings)
        shutdown = await app.get(WorkerShutdown)
        shutdown.event = finish_event
        self.wait_tasks_timeout = settings.shutdown_timeout_seconds
        self._active: set[asyncio.Task[object]] = set()

        try:
            await super().listen(finish_event)
        finally:
            finish_event.set()
            pending = tuple(self._active)

            for task in pending:
                task.cancel()

            await asyncio.gather(*pending, return_exceptions=True)

    @override
    async def callback(
        self,
        message: bytes | AckableMessage,
        raise_err: bool = False,
    ) -> None:
        current = asyncio.current_task()

        if current is None:
            await super().callback(message, raise_err)
            return

        self._active.add(current)

        try:
            await super().callback(message, raise_err)
        finally:
            self._active.discard(current)
