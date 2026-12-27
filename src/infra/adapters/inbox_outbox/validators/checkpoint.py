from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint, KafkaPartition
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    InvalidKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord


class KafkaCheckpointValidator:
    @staticmethod
    def source(source: KafkaPartition) -> None:
        identifiers = (
            source.cluster_id,
            source.topic_id,
            source.topic,
            source.consumer_group,
        )

        if any(
            not isinstance(value, str) or not value.strip() for value in identifiers
        ):
            raise InvalidKafkaCheckpointException()

        if type(source.partition) is not int or not 0 <= source.partition < 2**31:
            raise InvalidKafkaCheckpointException()

    @classmethod
    def validate(cls, checkpoint: KafkaCheckpoint) -> None:
        cls.source(checkpoint.source)

        for value in (checkpoint.next_offset, checkpoint.ownership_epoch):
            if type(value) is not int or not 0 <= value < 2**63:
                raise InvalidKafkaCheckpointException()

    @classmethod
    def receipt(cls, expected: KafkaCheckpoint, record: KafkaRecord) -> None:
        cls.validate(expected)

        if (
            expected.ownership_epoch == 0
            or KafkaCheckpointConvertor.to_partition(record) != expected.source
            or type(record.partition) is not int
            or type(record.offset) is not int
            or not 0 <= record.offset <= expected.next_offset
        ):
            raise InvalidKafkaCheckpointException()

    @classmethod
    def advance(cls, expected: KafkaCheckpoint, offset: int) -> None:
        cls.validate(expected)

        if (
            expected.ownership_epoch == 0
            or type(offset) is not int
            or offset != expected.next_offset
            or offset == 2**63 - 1
        ):
            raise InvalidKafkaCheckpointException()
