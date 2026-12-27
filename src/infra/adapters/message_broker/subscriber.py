import asyncio
import logging
from typing import TYPE_CHECKING, Any, override

from confluent_kafka import KafkaError, KafkaException, Message, TopicPartition
from faststream.confluent import Topic
from faststream.confluent.helpers import AsyncConfluentConsumer

from src.infra.adapters.log.constants import LogType
from src.infra.adapters.message_broker.partitions.types import (
    AcquirePartitions,
    KafkaGrant,
    PartitionKey,
)
from src.infra.exception import ConfigError

if TYPE_CHECKING:
    from src.infra.adapters.message_broker.assignment import KafkaAssignment

logger = logging.getLogger(__name__)

_OFFSET_ERRORS = frozenset(
    {
        KafkaError._AUTO_OFFSET_RESET,
        KafkaError.OFFSET_OUT_OF_RANGE,
        KafkaError._LOG_TRUNCATION,
        KafkaError._NO_OFFSET,
    }
)


class KafkaConsumer(AsyncConfluentConsumer):
    def __init__(
        self,
        *topics: Topic,
        assignment: KafkaAssignment,
        acquire: AcquirePartitions | None = None,
        **options: Any,
    ) -> None:
        if options.get("enable_auto_commit", True):
            raise ConfigError("Kafka consumer requires manual acknowledgement")

        options["auto_offset_reset"] = "error"
        super().__init__(*topics, **options)

        self._assignment = assignment
        self._acquire = acquire

    async def _prepare(self) -> bool:
        pending = self._assignment.pending()

        if pending is None:
            return False

        if self._acquire is None:
            raise ConfigError("Missing Kafka partition admission")

        generation, keys = pending
        loop = asyncio.get_running_loop()
        member = await loop.run_in_executor(self._thread_pool, self.consumer.memberid)
        grants = await self._acquire(generation, member or "", keys)

        if self._assignment.pending() != pending:
            return True

        await loop.run_in_executor(
            self._thread_pool, self._resume, generation, member, grants
        )
        return True

    def _resume(
        self,
        generation: int,
        member: str | None,
        grants: dict[PartitionKey, KafkaGrant],
    ) -> None:
        if not member or member != self.consumer.memberid():
            grants = {}

        self._assignment.activate(
            generation, {key: grant.epoch for key, grant in grants.items()}
        )

        for key, grant in grants.items():
            partition = TopicPartition(*key, grant.offset)

            try:
                self.consumer.seek(partition)
                self.consumer.resume([partition])

            except (KafkaException, RuntimeError) as error:
                self._assignment.block(*key)
                logger.error(
                    "Kafka partition could not resume",
                    extra={
                        "log_type": LogType.DEV,
                        "operation": "kafka_offset",
                        "topic": key[0],
                        "partition": key[1],
                        "error_type": type(error).__name__,
                    },
                )

    @override
    async def seek(self, topic: str, partition: int, offset: int) -> None:
        if self._assignment.blocked(topic, partition):
            loop = asyncio.get_running_loop()
            try:
                await loop.run_in_executor(
                    self._thread_pool,
                    self.consumer.pause,
                    [TopicPartition(topic, partition)],
                )
            except (KafkaException, RuntimeError) as error:
                logger.error(
                    "Kafka checkpoint blocked locally, pause failed",
                    extra={
                        "log_type": LogType.DEV,
                        "operation": "kafka_offset",
                        "topic": topic,
                        "partition": partition,
                        "error_type": type(error).__name__,
                    },
                )

            return

        await super().seek(topic, partition, offset)

    @override
    async def getone(self, timeout: float = 0.1) -> Message | None:
        loop = asyncio.get_running_loop()
        record = await loop.run_in_executor(self._thread_pool, self._poll, timeout)

        if await self._prepare():
            return None

        return record

    def _poll(self, timeout: float) -> Message | None:
        record = self.consumer.poll(timeout)

        if record is None or self._failed(record):
            return None

        if self._assignment.blocked(record.topic(), record.partition()):
            return None

        return record

    @override
    async def getmany(
        self, timeout: float = 0.1, max_records: int | None = 10
    ) -> tuple[Message, ...]:
        loop = asyncio.get_running_loop()
        records = await loop.run_in_executor(
            self._thread_pool, self._batch, timeout, max_records or 10
        )

        if await self._prepare():
            return ()

        return records

    def _batch(self, timeout: float, limit: int) -> tuple[Message, ...]:
        records = self.consumer.consume(num_messages=limit, timeout=timeout)
        accepted = [record for record in records if not self._failed(record)]

        return tuple(
            record
            for record in accepted
            if not self._assignment.blocked(record.topic(), record.partition())
        )

    def _failed(self, record: Message) -> bool:
        error = record.error()

        if error is None:
            return False

        if error.code() in _OFFSET_ERRORS:
            self._block(record, error)

        return True

    def _block(self, record: Message, error: KafkaError) -> None:
        topic = record.topic()
        partition = record.partition()
        offset = record.offset()
        outcome = "out_of_range"

        if error.code() == KafkaError._LOG_TRUNCATION:
            outcome = "truncated"
        elif error.code() == KafkaError._NO_OFFSET or offset is None:
            outcome = "missing"

        context = {
            "log_type": LogType.DEV,
            "operation": "kafka_offset",
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "error_code": error.code(),
            "outcome": outcome,
        }

        if topic is None or partition is None or partition < 0:
            logger.error("Kafka position error without partition", extra=context)
            return

        if not self._assignment.block(topic, partition):
            return

        try:
            self.consumer.pause([TopicPartition(topic, partition)])
        except (KafkaException, RuntimeError) as failure:
            logger.error(
                "Kafka partition blocked locally, pause failed",
                extra={**context, "error_type": type(failure).__name__},
            )
            return

        logger.error("Kafka partition paused, verify its position", extra=context)
