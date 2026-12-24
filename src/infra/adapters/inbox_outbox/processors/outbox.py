import logging
from dataclasses import dataclass

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.message_broker.exception import (
    EventSerializationException,
    SchemaCompatibilityException,
)
from src.infra.adapters.message_broker.message import Message
from src.infra.adapters.message_broker.port import MessageBroker
from src.infra.adapters.message_broker.routing import (
    KafkaEventRouter,
    KafkaRoutingError,
)

logger = logging.getLogger(__name__)


@dataclass
class OutboxProcessor:
    _outbox: Outbox
    _broker: MessageBroker
    _transactional_manager: TransactionalManager
    _router: KafkaEventRouter

    async def process_next(self) -> MessageStatus | None:
        async with self._transactional_manager.transaction():
            event = await self._outbox.get_next_pending(
                excluded_types=(
                    "guild.membership.recorded",
                    "guild.member_role.recorded",
                ),
            )

            if event is None:
                return None

            topic = None
            try:
                topic, key = self._router.route(event)
                with event_log_context(event, topic=topic):
                    await self._broker.publish_message(
                        key=key,
                        queue_name=topic,
                        p_message=Message(
                            id=event.event_id,
                            body=event,
                            headers={
                                "source_context": event.source_context,
                                "event_type": event.event_type,
                                "event_version": str(event.event_version),
                                "event_id": str(event.event_id),
                            },
                        ),
                    )
            except (
                KafkaRoutingError,
                EventSerializationException,
                SchemaCompatibilityException,
            ) as err:
                with event_log_context(event, topic=topic):
                    logger.error(
                        msg="Outbox processor: event rejected",
                        extra={
                            "event_id": event.event_id,
                            "topic": topic,
                            "error_type": type(err).__name__,
                            "log_type": LogType.DEV,
                        },
                    )
                    await self._outbox.mark_as_failed(event_id=event.event_id)
                return MessageStatus.FAILED

            await self._outbox.mark_as_published(event_id=event.event_id)

        return MessageStatus.PUBLISHED
