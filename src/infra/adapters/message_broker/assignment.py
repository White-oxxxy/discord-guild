from dataclasses import dataclass, field
from threading import Lock

from confluent_kafka import Consumer, TopicPartition

from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.topology import KafkaMetadataAdapter, KafkaRoutes


@dataclass(
    slots=True,
    kw_only=True,
)
class KafkaAssignment:
    _routes: KafkaRoutes
    _metadata: KafkaMetadataAdapter
    _lock: Lock = field(default_factory=Lock, init=False)
    _generation: int = field(default=0, init=False)
    _partitions: set[tuple[str, int]] = field(default_factory=set, init=False)
    _verified: int | None = field(default=None, init=False)

    def assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        with self._lock:
            self._generation += 1
            self._partitions.clear()

            if consumer.cluster_id(0) == self._routes.cluster_id:
                self._partitions.update((p.topic, p.partition) for p in partitions)

    def revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        with self._lock:
            self._generation += 1
            self._partitions.clear()

    async def admit(self, topic: str | None, partition: int | None) -> int:
        with self._lock:
            if (
                topic is None
                or partition is None
                or (topic, partition) not in self._partitions
            ):
                raise KafkaTopologyMismatchException()

            generation = self._generation
            if self._verified == generation:
                return generation

        await self._routes.verify(self._metadata)

        with self._lock:
            if self._generation != generation:
                raise KafkaTopologyMismatchException()

            self._verified = generation

        return generation

    def check(self, generation: int) -> None:
        with self._lock:
            if self._generation != generation or self._verified != generation:
                raise KafkaTopologyMismatchException()
