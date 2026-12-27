from abc import ABC, abstractmethod

from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint, KafkaPartition


class KafkaCheckpointStore(ABC):
    @abstractmethod
    async def read(self, source: KafkaPartition) -> KafkaCheckpoint | None: ...

    @abstractmethod
    async def initialize(self, source: KafkaPartition) -> KafkaCheckpoint: ...

    @abstractmethod
    async def acquire(self, expected: KafkaCheckpoint) -> KafkaCheckpoint: ...

    @abstractmethod
    async def advance(
        self, expected: KafkaCheckpoint, *, offset: int
    ) -> KafkaCheckpoint: ...
