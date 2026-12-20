import logging
from dataclasses import dataclass
from typing import override

from src.application.ports.event_bus import EventBus, PublishedEvent
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.exception.outbox import OutboxException
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.events import event_log_context

logger = logging.getLogger(__name__)


@dataclass
class EventBusAdapter(EventBus):
    _outbox: Outbox
    _convertor: DirectoryEventConvertor

    @override
    async def publish(self, event: PublishedEvent | tuple[PublishedEvent, ...]) -> None:
        if isinstance(event, tuple):
            await self._outbox.add_many(
                tuple(self._convertor.to_outbox_event(item) for item in event)
            )
            return

        outbox_event = self._convertor.to_outbox_event(event)

        with event_log_context(outbox_event, operation="event_bus.publish"):
            try:
                await self._outbox.add(event=outbox_event)

            except OutboxException as err:
                logger.exception(
                    msg="Event bus: Failed to send event to outbox",
                    extra={
                        "event_name": type(outbox_event).__name__,
                        "error_type": type(err).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                raise

            else:
                logger.debug(
                    msg="Event sent to outbox",
                    extra={
                        "event_name": type(outbox_event).__name__,
                        "log_type": LogType.DEV,
                    },
                )
