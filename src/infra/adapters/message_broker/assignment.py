import logging
from dataclasses import dataclass, field
from threading import Lock

from confluent_kafka import Consumer, KafkaException, TopicPartition

from src.infra.adapters.log.constants import LogType
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.partitions.types import PartitionKey
from src.infra.adapters.message_broker.topology import KafkaMetadataAdapter, KafkaRoutes

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class KafkaAssignment:
    _routes: KafkaRoutes
    _metadata: KafkaMetadataAdapter
    _lock: Lock = field(default_factory=Lock, init=False)
    _generation: int = field(default=0, init=False)
    _partitions: set[PartitionKey] = field(default_factory=set, init=False)
    _blocked: set[PartitionKey] = field(default_factory=set, init=False)
    _epochs: dict[PartitionKey, int] = field(default_factory=dict, init=False)
    _pending: bool = field(default=False, init=False)
    _verified: int | None = field(default=None, init=False)

    def assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        with self._lock:
            self._generation += 1
            self._partitions.clear()
            self._blocked.clear()
            self._epochs.clear()
            self._pending = False

            if consumer.cluster_id(0) == self._routes.cluster_id:
                self._partitions.update((p.topic, p.partition) for p in partitions)

    def hold(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self.assign(consumer, partitions)

        if not partitions:
            return

        with self._lock:
            self._pending = True

        try:
            consumer.assign(partitions)
            consumer.pause(partitions)

        except (KafkaException, RuntimeError) as error:
            with self._lock:
                self._blocked.update(self._partitions)
                self._partitions.clear()
                self._pending = False

            logger.error(
                "Kafka assignment blocked locally, initial pause failed",
                extra={
                    "log_type": LogType.DEV,
                    "operation": "kafka_assignment",
                    "error_type": type(error).__name__,
                },
            )

    def pending(self) -> tuple[int, tuple[PartitionKey, ...]] | None:
        with self._lock:
            if not self._pending:
                return None

            return self._generation, tuple(sorted(self._partitions | self._blocked))

    def activate(self, generation: int, epochs: dict[PartitionKey, int]) -> None:
        with self._lock:
            if (
                generation != self._generation
                or not self._pending
                or (epochs and self._verified != generation)
                or not epochs.keys() <= self._partitions
                or any(epoch < 1 for epoch in epochs.values())
            ):
                raise KafkaTopologyMismatchException()

            self._blocked.update(self._partitions.difference(epochs))
            self._partitions.intersection_update(epochs)
            self._epochs = epochs.copy()
            self._pending = False

    def epoch(self, generation: int, key: PartitionKey) -> int:
        with self._lock:
            epoch = self._epochs.get(key)

            if generation != self._generation or epoch is None:
                raise KafkaTopologyMismatchException()

            return epoch

    def revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        with self._lock:
            self._generation += 1
            paused = [
                item
                for item in partitions
                if self._pending or (item.topic, item.partition) in self._blocked
            ]
            self._partitions.clear()
            self._blocked.clear()
            self._epochs.clear()
            self._pending = False

        if not paused:
            return

        try:
            consumer.resume(paused)
        except (KafkaException, RuntimeError) as error:
            logger.error(
                "Could not release Kafka pauses on revocation",
                extra={
                    "log_type": LogType.DEV,
                    "operation": "kafka_offset",
                    "error_type": type(error).__name__,
                    "batch_size": len(paused),
                },
            )

    def block(
        self, topic: str, partition: int, *, generation: int | None = None
    ) -> bool:
        key = (topic, partition)

        with self._lock:
            if key not in self._partitions or (
                generation is not None and generation != self._generation
            ):
                return False

            self._partitions.remove(key)
            self._blocked.add(key)
            self._epochs.pop(key, None)

        return True

    def blocked(self, topic: str | None, partition: int | None) -> bool:
        with self._lock:
            return (topic, partition) in self._blocked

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
            if (
                self._generation != generation
                or (topic, partition) not in self._partitions
            ):
                raise KafkaTopologyMismatchException()

            self._verified = generation

        return generation

    async def revalidate(self, generation: int) -> None:
        self.check(generation)

        try:
            await self._routes.verify(self._metadata)

        except Exception:
            with self._lock:
                if self._verified == generation:
                    self._verified = None

            raise

        self.check(generation)

    def check(
        self, generation: int, *, partition: tuple[str, int] | None = None
    ) -> None:
        with self._lock:
            if (
                self._generation != generation
                or self._verified != generation
                or (partition is not None and partition not in self._partitions)
            ):
                raise KafkaTopologyMismatchException()
