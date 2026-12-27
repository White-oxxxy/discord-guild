import asyncio
import logging

from asyncpg import PostgresError
from dishka import AsyncContainer
from faststream import AckPolicy
from faststream.confluent import KafkaBroker, KafkaMessage
from faststream.exceptions import NackMessage
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    KafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantinePendingException,
)
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.exception import InvalidKafkaRecordException
from src.infra.adapters.message_broker.factory import KafkaBrokerFactory
from src.infra.adapters.message_broker.partitions.ownership import KafkaOwnership
from src.infra.adapters.message_broker.partitions.types import KafkaGrant, PartitionKey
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

    async def acquire(
        generation: int, member: str, keys: tuple[PartitionKey, ...]
    ) -> dict[PartitionKey, KafkaGrant]:
        for attempt in range(1, settings.assignment_max_attempts + 1):
            if assignment.pending() != (generation, keys):
                return {}

            try:
                async with app() as request:
                    ownership = await request.get(KafkaOwnership)
                    return await ownership.acquire(generation, member, keys)

            except (InfraException, SQLAlchemyError, PostgresError, OSError) as error:
                logger.exception(
                    "Kafka assignment could not be verified",
                    exc_info=False,
                    extra={
                        "log_type": LogType.DEV,
                        "operation": "kafka_assignment",
                        "attempt": attempt,
                        "error_type": type(error).__name__,
                    },
                )

                if attempt < settings.assignment_max_attempts:
                    await asyncio.sleep(settings.error_interval_ms / 1000)

        return {}

    KafkaBrokerFactory.configure_consumer(broker, assignment, acquire=acquire)

    @broker.subscriber(
        *routes.topics,
        on_assign=assignment.hold,
        on_revoke=assignment.revoke,
        on_lost=assignment.revoke,
        group_id=settings.group_id,
        ack_policy=AckPolicy.NACK_ON_ERROR,
        no_reply=True,
    )
    async def receive(message: KafkaMessage) -> None:
        topic = partition = generation = None

        try:
            record = message.raw_message
            if isinstance(record, tuple):
                raise InvalidKafkaRecordException()

            topic = record.topic()
            partition = record.partition()

            if topic is None or partition is None:
                raise InvalidKafkaRecordException()

            generation = await assignment.admit(topic, partition)

            async with app() as request:
                consumer = await request.get(CollectorConsumer)
                await consumer.consume(record, generation=generation)

            assignment.check(generation, partition=(topic, partition))

        except (
            InfraException,
            KafkaRoutingError,
            SQLAlchemyError,
            PostgresError,
            OSError,
        ) as error:
            if (
                isinstance(error, KafkaCheckpointException)
                and topic is not None
                and partition is not None
                and generation is not None
            ):
                assignment.block(topic, partition, generation=generation)

            if not isinstance(error, QuarantinePendingException):
                logger.exception(
                    "Kafka delivery not confirmed",
                    exc_info=False,
                    extra={
                        "log_type": LogType.DEV,
                        "error_type": type(error).__name__,
                        "topic": topic,
                        "partition": partition,
                    },
                )

            await asyncio.sleep(settings.error_interval_ms / 1000)
            raise NackMessage() from None

    await broker.start()
