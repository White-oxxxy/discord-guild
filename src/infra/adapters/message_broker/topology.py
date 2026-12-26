import asyncio
from dataclasses import dataclass

from confluent_kafka import KafkaException, TopicCollection
from discord_python_common.kafka import (
    KafkaMetadataSnapshot,
    KafkaTopicMetadata,
    KafkaTopology,
    KafkaTopologyException,
    topic_id_from_bits,
)

from src.infra.adapters.inbox_outbox.convertors.contracts import IntegrationEventTypeMap
from src.infra.adapters.message_broker.exception import (
    KafkaMetadataUnavailableException,
    KafkaTopologyMismatchException,
)
from src.infra.adapters.message_broker.factory import KafkaAdminFactory
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.exception import ConfigError


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaMetadataAdapter:
    _factory: KafkaAdminFactory
    _settings: KafkaSettings

    def _read(self, topics: tuple[str, ...]) -> KafkaMetadataSnapshot:
        admin = self._factory.create()
        timeout = self._settings.metadata_timeout_ms / 1000
        cluster = admin.describe_cluster(request_timeout=timeout)
        descriptions = admin.describe_topics(
            TopicCollection(list(topics)), request_timeout=timeout
        )

        cluster_id = cluster.result(timeout=timeout).cluster_id
        metadata: list[KafkaTopicMetadata] = []

        for future in descriptions.values():
            description = future.result(timeout=timeout)
            identity = description.topic_id
            if identity is None:
                raise KafkaTopologyMismatchException()

            metadata.append(
                KafkaTopicMetadata(
                    physical_name=description.name,
                    topic_id=topic_id_from_bits(
                        identity.get_most_significant_bits(),
                        identity.get_least_significant_bits(),
                    ),
                )
            )

        return KafkaMetadataSnapshot(cluster_id=cluster_id, topics=tuple(metadata))

    async def verify(self, topology: KafkaTopology, topics: tuple[str, ...]) -> None:
        try:
            snapshot = await asyncio.to_thread(self._read, topics)
            topology.verify(snapshot)
        except KafkaTopologyException as error:
            raise KafkaTopologyMismatchException() from error
        except (KafkaException, TimeoutError) as error:
            raise KafkaMetadataUnavailableException() from error


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaRoutes:
    _topology: KafkaTopology
    topics: tuple[str, ...]

    @property
    def cluster_id(self) -> str:
        return self._topology.cluster_id

    @property
    def topic_ids(self) -> tuple[tuple[str, str], ...]:
        return tuple((topic, self.topic_id(topic)) for topic in self.topics)

    def topic_id(self, physical: str) -> str:
        try:
            return self._topology.by_physical(physical).topic_id
        except KafkaTopologyException as error:
            raise KafkaTopologyMismatchException() from error

    def logical(self, physical: str) -> str:
        try:
            return self._topology.by_physical(physical).logical_name
        except KafkaTopologyException as error:
            raise KafkaTopologyMismatchException() from error

    def physical(self, logical: str) -> str:
        try:
            return self._topology.by_logical(logical).physical_name
        except KafkaTopologyException as error:
            raise KafkaTopologyMismatchException() from error

    async def verify(self, metadata: KafkaMetadataAdapter) -> None:
        await metadata.verify(self._topology, self.topics)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaRoutesFactory:
    _settings: KafkaSettings
    _contracts: IntegrationEventTypeMap
    _router: KafkaEventRouter

    def create(self, *, outgoing: bool) -> KafkaRoutes:
        if self._settings.topology is None:
            raise ConfigError("Missing kafka.topology")

        required = self._router.topics(
            {
                contract.__name__
                for contract in self._contracts.values()
                if self._contracts.can_publish(contract) == outgoing
            }
        )

        try:
            topology = KafkaTopology(self._settings.topology, required=set(required))
        except KafkaTopologyException as error:
            raise KafkaTopologyMismatchException() from error

        return KafkaRoutes(
            _topology=topology,
            topics=tuple(topology.by_logical(name).physical_name for name in required),
        )
