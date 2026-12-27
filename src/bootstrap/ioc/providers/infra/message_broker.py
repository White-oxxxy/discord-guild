from collections.abc import AsyncIterator

from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from dishka import Provider, Scope, provide
from faststream.confluent import KafkaBroker

from src.infra.adapters.inbox_outbox.adapters.quarantine_reader import (
    SQLAlchemyQuarantineReader,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import QuarantineReader
from src.infra.adapters.inbox_outbox.processors.outbox import OutboxProcessor
from src.infra.adapters.inbox_outbox.processors.quarantine import QuarantineProcessor
from src.infra.adapters.inbox_outbox.quarantine import QuarantineSource
from src.infra.adapters.message_broker.adapter import FastStreamKafkaAdapter
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.factory import (
    KafkaAdminFactory,
    KafkaBrokerFactory,
    SchemaRegistryClientFactory,
)
from src.infra.adapters.message_broker.headers import CollectorHeadersValidator
from src.infra.adapters.message_broker.intake import QuarantineIntake
from src.infra.adapters.message_broker.partitions.ownership import KafkaOwnership
from src.infra.adapters.message_broker.partitions.reader import KafkaGroupReader
from src.infra.adapters.message_broker.port import MessageBroker
from src.infra.adapters.message_broker.producer import GuildKafkaProducer
from src.infra.adapters.message_broker.quarantine import QuarantineRetryPolicy
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.adapters.message_broker.schema_registry import SchemaRegistryCodec
from src.infra.adapters.message_broker.settings import (
    KafkaSettings,
    QuarantineRetrySettings,
    SchemaRegistrySettings,
)
from src.infra.adapters.message_broker.topology import (
    KafkaMetadataAdapter,
    KafkaRoutes,
    KafkaRoutesFactory,
)
from src.infra.exception import ConfigError


class MessageBrokerProvider(Provider):
    def __init__(self, *, outgoing: bool) -> None:
        super().__init__()
        self._outgoing = outgoing

    routes_factory = provide(KafkaRoutesFactory, scope=Scope.APP)
    admin_factory = provide(KafkaAdminFactory, scope=Scope.APP)
    metadata = provide(KafkaMetadataAdapter, scope=Scope.APP)

    @provide(scope=Scope.APP)
    async def routes(
        self,
        factory: KafkaRoutesFactory,
        metadata: KafkaMetadataAdapter,
    ) -> KafkaRoutes:
        routes = factory.create(outgoing=self._outgoing)
        await routes.verify(metadata)

        return routes

    router = provide(KafkaEventRouter, scope=Scope.APP)
    kafka_factory = provide(KafkaBrokerFactory, scope=Scope.APP)
    registry_factory = provide(SchemaRegistryClientFactory, scope=Scope.APP)

    @provide(scope=Scope.APP)
    async def kafka(
        self, factory: KafkaBrokerFactory, settings: KafkaSettings
    ) -> AsyncIterator[KafkaBroker]:
        broker = factory.create(outgoing=self._outgoing)
        producer = None

        if self._outgoing and settings.topology is not None:
            producer = GuildKafkaProducer(cluster_id=settings.topology.cluster_id)
            broker.config.broker_config.producer = producer

        try:
            await broker.connect()
            if producer is not None:
                await producer.verify_connection(settings.metadata_timeout_ms)

            yield broker
        finally:
            await broker.stop()

    @provide(scope=Scope.APP)
    async def schema_registry(
        self, factory: SchemaRegistryClientFactory
    ) -> AsyncIterator[AsyncSchemaRegistryClient]:
        async with factory.create() as client:
            yield client

    @provide(scope=Scope.APP)
    def codec(
        self, client: AsyncSchemaRegistryClient, settings: SchemaRegistrySettings
    ) -> SchemaRegistryCodec:
        return SchemaRegistryCodec(client, auto_register=settings.auto_register)


class ConsumerProvider(Provider):
    groups = provide(KafkaGroupReader, scope=Scope.APP)
    ownership = provide(KafkaOwnership, scope=Scope.REQUEST)
    assignment = provide(KafkaAssignment, scope=Scope.APP)
    headers = provide(CollectorHeadersValidator, scope=Scope.APP)
    decoder = provide(CollectorRecordDecoder, scope=Scope.APP)
    record_codec = provide(KafkaRecordCodec, scope=Scope.APP)
    intake = provide(QuarantineIntake, scope=Scope.REQUEST)
    consumer = provide(CollectorConsumer, scope=Scope.REQUEST)
    retry_policy = provide(QuarantineRetryPolicy, scope=Scope.APP)
    reader = provide(
        SQLAlchemyQuarantineReader, provides=QuarantineReader, scope=Scope.APP
    )
    quarantine = provide(QuarantineProcessor, scope=Scope.REQUEST)

    @provide(scope=Scope.APP)
    def retry_settings(self, settings: KafkaSettings) -> QuarantineRetrySettings:
        return settings.quarantine

    @provide(scope=Scope.APP)
    def source(self, settings: KafkaSettings, routes: KafkaRoutes) -> QuarantineSource:
        return QuarantineSource(
            cluster_id=routes.cluster_id,
            consumer_group=settings.group_id,
            topics=routes.topic_ids,
        )


class OutboxProvider(Provider):
    outbox = provide(OutboxProcessor, scope=Scope.REQUEST)

    @provide(scope=Scope.APP)
    def message_broker(
        self, routes: KafkaRoutes, codec: SchemaRegistryCodec, broker: KafkaBroker
    ) -> MessageBroker:
        producer = broker.config.broker_config.producer
        if not isinstance(producer, GuildKafkaProducer):
            raise ConfigError("Missing Guild Outbox producer")

        return FastStreamKafkaAdapter(broker, routes, producer, codec)
