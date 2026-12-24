import asyncio

from dishka import AsyncContainer
from faststream import AckPolicy
from faststream.confluent import KafkaBroker, KafkaMessage
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.exception import InvalidKafkaRecordException
from src.infra.adapters.message_broker.schema_registry import SchemaRegistryCodec
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.adapters.message_broker.topology import KafkaRoutes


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
                await consumer.consume(record)

            assignment.check(generation)
        except Exception:
            await asyncio.sleep(settings.error_interval_ms / 1000)
            raise

    await broker.start()
