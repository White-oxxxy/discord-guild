from dataclasses import dataclass

from confluent_kafka import Message

from src.infra.adapters.exception import InfraAdaptersException
from src.infra.adapters.inbox_outbox.processors.receipt import KafkaInboxWriter
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.intake import QuarantineIntake
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CollectorConsumer:
    _decoder: CollectorRecordDecoder
    _intake: QuarantineIntake
    _assignment: KafkaAssignment
    _writer: KafkaInboxWriter

    async def consume(self, record: Message, *, generation: int) -> None:
        source = self._intake.capture(record, generation)
        expected, entry = await self._intake.lookup(source, generation)
        replay = entry is not None or source.offset < expected.next_offset
        event = None

        try:
            event = await self._decoder.decode(record)

            if replay:
                await self._assignment.revalidate(generation)

            self._assignment.check(
                generation, partition=(source.topic, source.partition)
            )
            await self._writer.write(source, event, expected=expected)

        except InfraAdaptersException as error:
            if not replay:
                await self._intake.register(source, generation, error, event)

            raise
