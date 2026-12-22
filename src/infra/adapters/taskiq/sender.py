import asyncio
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime

from taskiq.kicker import AsyncKicker

from src.infra.adapters.event_store.metrics import ReviewQueue
from src.infra.adapters.event_store.notifications import ReviewNotifications
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.taskiq.broker import TaskiqKafkaBroker
from src.infra.adapters.taskiq.settings import SignalSenderSettings, TaskiqKafkaSettings

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class ReviewSignalSender:
    _notifications: ReviewNotifications
    _broker: TaskiqKafkaBroker
    _kafka: TaskiqKafkaSettings
    _settings: SignalSenderSettings
    _startup: asyncio.Lock = field(default_factory=asyncio.Lock, init=False)

    async def run(self) -> None:
        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(
                    self._listen("reassessment", self._kafka.reassessment_topic)
                )
                group.create_task(
                    self._listen("reevaluation", self._kafka.reevaluation_topic)
                )

        finally:
            try:
                async with asyncio.timeout(self._settings.shutdown_timeout_seconds):
                    await self._broker.shutdown()

            except Exception:
                logger.exception(
                    "Failed to close review signal producer",
                    extra={"log_type": LogType.DEV},
                )

    async def _listen(self, queue: ReviewQueue, topic: str) -> None:
        ready = self._notifications.ready[queue]

        while True:
            await ready.wait()
            ready.clear()

            try:
                async with self._startup:
                    await self._broker.startup()

                signal: AsyncKicker[[], None] = AsyncKicker(
                    task_name=f"guild.{queue}",
                    broker=self._broker,
                    labels={
                        "kafka_topic": topic,
                        "created_at": datetime.now(UTC).isoformat(),
                    },
                )
                await signal.kiq()

            except Exception:
                logger.exception(
                    "Failed to send review signal",
                    extra={"log_type": LogType.DEV, "topic": topic},
                )

            await asyncio.sleep(self._settings.interval_ms / 1000)
