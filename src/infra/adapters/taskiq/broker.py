import asyncio
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack
from ssl import SSLContext
from typing import TypedDict, override

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import ProducerClosed
from taskiq import AsyncBroker, BrokerMessage

from src.infra.adapters.taskiq.exception import (
    BrokerClientUnavailableException,
    InvalidSignalTopicException,
    MissingKafkaTopicsException,
)
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings


class KafkaOptions(TypedDict, total=False):
    bootstrap_servers: str
    client_id: str
    security_protocol: str
    ssl_context: SSLContext
    sasl_mechanism: str
    sasl_plain_username: str
    sasl_plain_password: str


class TaskiqKafkaBroker(AsyncBroker):
    def __init__(self, *, settings: TaskiqKafkaSettings, options: KafkaOptions) -> None:
        super().__init__()
        self._settings = settings
        self._options = options
        self._topics = (settings.reassessment_topic, settings.reevaluation_topic)
        self._resources: AsyncExitStack | None = None
        self._producer: AIOKafkaProducer | None = None
        self._consumer: AIOKafkaConsumer | None = None

    async def _check_topics(self) -> None:
        admin = AIOKafkaAdminClient(**self._options)

        try:
            await admin.start()
            available = set(await admin.list_topics())
            missing = tuple(topic for topic in self._topics if topic not in available)

            if missing:
                raise MissingKafkaTopicsException(topics=missing)

        finally:
            await admin.close()

    @override
    async def startup(self) -> None:
        if self._resources is not None:
            return

        await self._check_topics()
        settings = self._settings

        async with AsyncExitStack() as stack:
            stack.push_async_callback(super().shutdown)
            await super().startup()

            if self.is_worker_process:
                consumer = AIOKafkaConsumer(
                    *self._topics,
                    **self._options,
                    group_id=settings.group_id,
                    auto_offset_reset=settings.auto_offset_reset,
                    enable_auto_commit=True,
                    auto_commit_interval_ms=settings.auto_commit_interval_ms,
                )
                stack.push_async_callback(consumer.stop)
                await consumer.start()
                self._consumer = consumer

            else:
                producer = AIOKafkaProducer(
                    **self._options,
                    acks=settings.acks,
                    enable_idempotence=settings.enable_idempotence,
                )
                stack.push_async_callback(self._stop_producer, producer)
                await producer.start()
                self._producer = producer

            self._resources = stack.pop_all()

    @staticmethod
    async def _stop_producer(producer: AIOKafkaProducer) -> None:
        try:
            await producer.stop()

        except asyncio.CancelledError:
            try:
                producer._message_accumulator.fail_all(ProducerClosed())

                async with asyncio.timeout(0.5):
                    await producer._sender.close()

            finally:
                await producer.client.close()

            raise

    @override
    async def shutdown(self) -> None:
        resources = self._resources
        self._resources = None
        self._consumer = None
        self._producer = None

        if resources is not None:
            await resources.aclose()

    @override
    async def kick(self, message: BrokerMessage) -> None:
        if self._producer is None:
            raise BrokerClientUnavailableException(client="producer")

        topic = message.labels.get("kafka_topic")

        if topic not in self._topics:
            raise InvalidSignalTopicException()

        await self._producer.send_and_wait(topic, value=message.message)

    @override
    async def listen(self) -> AsyncGenerator[bytes]:
        if self._consumer is None:
            raise BrokerClientUnavailableException(client="consumer")

        async for record in self._consumer:
            if record.value is not None:
                yield record.value
