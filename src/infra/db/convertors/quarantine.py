from adaptix.conversion import impl_converter

from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord, QuarantineEntry
from src.infra.db.models.quarantine import KafkaQuarantineModel


class QuarantineModelConvertor:
    @staticmethod
    @impl_converter
    def to_record(model: KafkaQuarantineModel) -> KafkaRecord: ...

    @staticmethod
    @impl_converter
    def to_entry(
        model: KafkaQuarantineModel, *, record: KafkaRecord
    ) -> QuarantineEntry: ...
