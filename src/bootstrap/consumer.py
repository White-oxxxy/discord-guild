import asyncio
import logging

from asyncpg import PostgresError
from dishka import AsyncContainer
from faststream import AckPolicy
from faststream.confluent import KafkaBroker, KafkaMessage
from faststream.exceptions import NackMessage
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantinePendingException,
)
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.exception import InvalidKafkaRecordException
from src.infra.adapters.message_broker.routing import KafkaRoutingError
from src.infra.adapters.message_broker.schema_registry import SchemaRegistryCodec
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.adapters.message_broker.topology import KafkaRoutes
from src.infra.exception import InfraException

logger = logging.getLogger(__name__)


async def start_consumer(app: AsyncContainer) -> None:
    routes = await app.get(KafkaRoutes)
    assignment = await app.get(KafkaAssignment)
    await app.get(AsyncEngine)
    await app.get(SchemaRegistryCodec)
    broker = await app.get(KafkaBroker)
    settings = await app.get(KafkaSettings)

    @broker.subscriber(
        *routes.topics,
        on_assign=assignment.assign,
        on_revoke=assignment.revoke,
        on_lost=assignment.revoke,
        group_id=settings.group_id,
        auto_offset_reset="earliest",
        ack_policy=AckPolicy.NACK_ON_ERROR,
        no_reply=True,
    )
    async def receive(message: KafkaMessage) -> None:
        try:
            record = message.raw_message
            if isinstance(record, tuple):
                raise InvalidKafkaRecordException()

            generation = await assignment.admit(record.topic(), record.partition())

            async with app() as request:
                consumer = await request.get(CollectorConsumer)
                await consumer.consume(record, generation=generation)

            assignment.check(generation)

        except (
            InfraException,
            KafkaRoutingError,
            SQLAlchemyError,
            PostgresError,
            OSError,
        ) as error:
            if not isinstance(error, QuarantinePendingException):
                logger.exception(
                    "Kafka delivery not confirmed",
                    exc_info=False,
                    extra={
                        "log_type": LogType.DEV,
                        "error_type": type(error).__name__,
                    },
                )

            await asyncio.sleep(settings.error_interval_ms / 1000)
            raise NackMessage() from None

    await broker.start()
