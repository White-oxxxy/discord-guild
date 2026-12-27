from adaptix.conversion import impl_converter

from src.infra.adapters.inbox_outbox.checkpoint import KafkaPartition
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord


class KafkaCheckpointConvertor:
    @staticmethod
    @impl_converter
    def to_partition(record: KafkaRecord) -> KafkaPartition: ...
