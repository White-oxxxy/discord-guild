import logging
from dataclasses import dataclass

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint, KafkaPartition
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    InvalidKafkaCheckpointException,
    StaleKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.partitions.reader import KafkaGroupReader
from src.infra.adapters.message_broker.partitions.recovery import (
    PartitionAssessment,
    assess_partition,
)
from src.infra.adapters.message_broker.partitions.types import (
    KafkaGrant,
    KafkaPosition,
    PartitionKey,
)
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.adapters.message_broker.topology import KafkaMetadataAdapter, KafkaRoutes

logger = logging.getLogger(__name__)


def rejection(
    position: KafkaPosition, checkpoint: KafkaCheckpoint | None
) -> str | None:
    if position.committed is None:
        return "missing"

    if not 0 <= position.earliest <= position.committed <= position.end:
        return "out_of_range"

    if checkpoint is None:
        return "uninitialized"

    if position.committed > checkpoint.next_offset:
        return "ahead"

    if checkpoint.next_offset > position.end:
        return "truncated"

    return None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaOwnership:
    _routes: KafkaRoutes
    _metadata: KafkaMetadataAdapter
    _settings: KafkaSettings
    _assignment: KafkaAssignment
    _groups: KafkaGroupReader
    _store: KafkaCheckpointStore
    _manager: TransactionalManager

    def _source(self, key: PartitionKey) -> KafkaPartition:
        topic, partition = key
        return KafkaPartition(
            cluster_id=self._routes.cluster_id,
            topic_id=self._routes.topic_id(topic),
            consumer_group=self._settings.group_id,
            topic=topic,
            partition=partition,
        )

    async def assess(self, group: str) -> list[PartitionAssessment]:
        if group != self._settings.group_id:
            raise KafkaTopologyMismatchException()

        await self._routes.verify(self._metadata)
        before = await self._groups.positions(diagnostic=True)
        sources = {key: self._source(key) for key in sorted(before)}

        async with self._manager.transaction():
            checkpoints = {
                key: await self._store.read(source) for key, source in sources.items()
            }

        after = await self._groups.positions(diagnostic=True)
        await self._routes.verify(self._metadata)

        if not before or before.keys() != after.keys():
            raise KafkaTopologyMismatchException()

        for key, previous in before.items():
            current = after[key]

            if (
                current.committed != previous.committed
                or current.earliest != previous.earliest
                or current.end < previous.end
            ):
                raise StaleKafkaCheckpointException()

        return [
            assess_partition(source, after[key], checkpoints[key])
            for key, source in sources.items()
        ]

    async def initialize(self, group: str) -> None:
        if group != self._settings.group_id:
            raise KafkaTopologyMismatchException()

        positions = await self._groups.positions()

        if not positions or any(
            item.earliest != 0 or item.committed != 0 or item.end < 0
            for item in positions.values()
        ):
            raise InvalidKafkaCheckpointException()

        await self._routes.verify(self._metadata)

        async with self._manager.transaction():
            for key in sorted(positions):
                await self._store.initialize(self._source(key))

    async def acquire(
        self,
        generation: int,
        member: str,
        keys: tuple[PartitionKey, ...],
    ) -> dict[PartitionKey, KafkaGrant]:
        if not keys or not member:
            raise KafkaTopologyMismatchException()

        available = [key for key in keys if not self._assignment.blocked(*key)]

        if not available:
            return {}

        async with self._manager.transaction():
            previous = {
                key: await self._store.read(self._source(key)) for key in available
            }

        if await self._assignment.admit(*available[0]) != generation:
            raise KafkaTopologyMismatchException()

        positions = await self._groups.positions(member=member, keys=keys)
        grants: dict[PartitionKey, KafkaGrant] = {}

        async with self._manager.transaction():
            for key, checkpoint in previous.items():
                self._assignment.check(generation, partition=key)
                position = positions[key]
                reason = rejection(position, checkpoint)

                if (
                    reason is not None
                    or checkpoint is None
                    or position.committed is None
                ):
                    if reason == "ahead" and checkpoint is not None:
                        latest = await self._store.read(checkpoint.source)

                        if latest != checkpoint:
                            raise StaleKafkaCheckpointException()

                    logger.error(
                        "Kafka partition paused, verify its checkpoint",
                        extra={
                            "log_type": LogType.DEV,
                            "operation": "kafka_offset",
                            "topic": key[0],
                            "partition": key[1],
                            "offset": position.committed,
                            "next_offset": checkpoint.next_offset
                            if checkpoint
                            else None,
                            "outcome": reason,
                        },
                    )
                    continue

                owner = await self._store.acquire(checkpoint)

                if owner.next_offset > position.end:
                    raise StaleKafkaCheckpointException()

                grants[key] = KafkaGrant(
                    offset=position.committed, epoch=owner.ownership_epoch
                )

            self._assignment.check(generation)

        return grants
