import logging
from dataclasses import dataclass
from typing import override

from faststream.confluent import KafkaBroker

from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.message_broker.exception import (
    IncorrectMessageBodyException,
    MessagePublishException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.message import Message
from src.infra.adapters.message_broker.port import MessageBroker
from src.infra.adapters.message_broker.producer import GuildKafkaProducer
from src.infra.adapters.message_broker.schema_registry import SchemaRegistryCodec
from src.infra.adapters.message_broker.topology import KafkaRoutes

logger = logging.getLogger(__name__)


@dataclass
class FastStreamKafkaAdapter(MessageBroker):
    broker: KafkaBroker
    routes: KafkaRoutes
    producer: GuildKafkaProducer
    schema_registry: SchemaRegistryCodec | None = None

    @override
    async def publish_message(
        self,
        key: str | None,
        queue_name: str,
        p_message: Message,
    ) -> None:
        queue_name = self.routes.physical(queue_name)
        body = p_message.body

        fields = {
            "message_id": p_message.id,
            "topic": queue_name,
            "partition": p_message.partition,
            "operation": "kafka.publish",
        }
        context = (
            event_log_context(body, **fields)
            if isinstance(body, BaseIntegrationEvent)
            else LogContext(**fields)
        )

        with context:
            if (
                isinstance(body, BaseIntegrationEvent)
                and self.schema_registry is not None
            ):
                body = await self.schema_registry.encode(
                    topic=queue_name,
                    event=body,
                )

            elif not isinstance(body, bytes):
                logger.warning(
                    msg="Confluent broker: unsupported message body!",
                    extra={
                        "message_id": p_message.id,
                        "topic": queue_name,
                        "log_type": LogType.DEV,
                    },
                )

                raise IncorrectMessageBodyException()

            self.producer.check_cluster()

            try:
                _ = await self.broker.publish(
                    body,
                    topic=queue_name,
                    key=key.encode("utf-8") if key is not None else None,
                    partition=p_message.partition,
                    timestamp_ms=p_message.timestamp_ms,
                    headers=p_message.headers,
                    no_confirm=False,
                )

            except Exception as err:
                logger.exception(
                    msg="Confluent broker: failed to publish message",
                    extra={
                        "message_id": p_message.id,
                        "topic": queue_name,
                        "error_type": type(err).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                raise MessagePublishException(
                    message_id=p_message.id,
                    topic=queue_name,
                ) from err

            else:
                self.producer.check_cluster()
                logger.info(
                    msg="Confluent broker: Message published!",
                    extra={
                        "message_id": p_message.id,
                        "topic": queue_name,
                        "log_type": LogType.DEV,
                    },
                )
