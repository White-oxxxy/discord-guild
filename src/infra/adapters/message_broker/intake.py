import logging
from dataclasses import dataclass
from datetime import timedelta
from functools import partial

from confluent_kafka import Message

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    StaleKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantinePendingException,
)
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    KafkaRecord,
    ProcessingBarrier,
    QuarantineEntry,
    QuarantineStatus,
)
from src.infra.adapters.inbox_outbox.validators.checkpoint import (
    KafkaCheckpointValidator,
)
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.quarantine import QuarantineRetryPolicy
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.adapters.message_broker.topology import KafkaRoutes
from src.infra.adapters.transactional_manager.retry import TransactionRetry

logger = logging.getLogger(__name__)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineIntake:
    _assignment: KafkaAssignment
    _routes: KafkaRoutes
    _settings: KafkaSettings
    _records: KafkaRecordCodec
    _policy: QuarantineRetryPolicy
    _quarantine: Quarantine
    _checkpoints: KafkaCheckpointStore
    _manager: TransactionalManager
    _retry: TransactionRetry

    def capture(self, message: Message, generation: int) -> KafkaRecord:
        topic = message.topic()
        partition = message.partition()

        if topic is None or partition is None or topic not in self._routes.topics:
            raise KafkaTopologyMismatchException()

        self._assignment.check(generation, partition=(topic, partition))

        return self._records.encode(
            message,
            cluster_id=self._routes.cluster_id,
            topic_id=self._routes.topic_id(topic),
            consumer_group=self._settings.group_id,
        )

    async def lookup(
        self, record: KafkaRecord, generation: int
    ) -> tuple[KafkaCheckpoint, QuarantineEntry | None]:
        checkpoint, entry = await self._retry.run(
            partial(self._find, record, generation)
        )

        if entry is not None and entry.status is not QuarantineStatus.ADMITTED:
            raise QuarantinePendingException()

        return checkpoint, entry

    async def _checkpoint(
        self, record: KafkaRecord, generation: int
    ) -> KafkaCheckpoint:
        epoch = self._assignment.epoch(generation, (record.topic, record.partition))
        checkpoint = await self._checkpoints.read(
            KafkaCheckpointConvertor.to_partition(record)
        )

        if checkpoint is None or checkpoint.ownership_epoch != epoch:
            raise StaleKafkaCheckpointException()

        KafkaCheckpointValidator.receipt(checkpoint, record)
        return checkpoint

    async def _find(
        self, record: KafkaRecord, generation: int
    ) -> tuple[KafkaCheckpoint, QuarantineEntry | None]:
        async with self._manager.transaction():
            checkpoint = await self._checkpoint(record, generation)
            return checkpoint, await self._quarantine.find(record)

    async def register(
        self,
        record: KafkaRecord,
        generation: int,
        error: Exception,
        event: BaseIntegrationEvent | None,
    ) -> None:
        status = self._policy.initial_status(error)

        if status is None:
            return

        await self._assignment.revalidate(generation)
        delay = (
            self._policy.delay(attempts=0)
            if status is QuarantineStatus.WAITING
            else None
        )
        barrier = self._policy.barrier(event)
        code = type(error).__name__

        entry = await self._retry.run(
            partial(self._register, record, generation, code, barrier, delay)
        )

        logger.warning(
            "Collector record quarantined",
            extra={
                "log_type": LogType.DEV,
                "quarantine_id": entry.id,
                "error_type": entry.error_code,
                "status": entry.status.value,
                "topic": record.topic,
                "partition": record.partition,
                "offset": record.offset,
            },
        )

        raise QuarantinePendingException() from None

    async def _register(
        self,
        record: KafkaRecord,
        generation: int,
        code: str,
        barrier: ProcessingBarrier,
        delay: timedelta | None,
    ) -> QuarantineEntry:
        self._assignment.check(generation)

        async with self._manager.transaction():
            checkpoint = await self._checkpoint(record, generation)

            if checkpoint.next_offset != record.offset:
                raise StaleKafkaCheckpointException()

            entry = await self._quarantine.register(
                record, error_code=code, barriers=(barrier,), retry_after=delay
            )
            self._assignment.check(generation)

        return entry
