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
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.log.events import event_log_context

logger = logging.getLogger(__name__)


@dataclass
class EventBusAdapter(EventBus):
    _outbox: Outbox
    _convertor: DirectoryEventConvertor

    @override
    async def publish(self, event: PublishedEvent | tuple[PublishedEvent, ...]) -> None:
        if isinstance(event, tuple):
            if not event:
                return

            events = tuple(self._convertor.to_outbox_event(item) for item in event)
            context = LogContext(operation="event_bus.publish", event_count=len(events))
            details = {"event_count": len(events), "log_type": LogType.DEV}
            write = self._outbox.add_many(events)

        else:
            outgoing = self._convertor.to_outbox_event(event)
            context = event_log_context(outgoing, operation="event_bus.publish")
            details = {"event_name": type(outgoing).__name__, "log_type": LogType.DEV}
            write = self._outbox.add(event=outgoing)

        with context:
            try:
                await write

            except OutboxException as err:
                logger.exception(
                    msg="Event bus: Failed to send event to outbox",
                    extra={**details, "error_type": type(err).__name__},
                )
                raise

            logger.debug(msg="Event sent to outbox", extra=details)
