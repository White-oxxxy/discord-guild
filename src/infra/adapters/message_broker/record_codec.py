from confluent_kafka import Message
from msgspec import DecodeError, msgpack

from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.inbox_outbox.validators.quarantine import KafkaRecordValidator
from src.infra.adapters.message_broker.exception import (
    InvalidKafkaHeadersException,
    InvalidKafkaRecordException,
    UnsupportedKafkaHeadersVersionException,
)
from src.infra.adapters.message_broker.headers import native_headers

_HEADER_VERSION = b"\x01"


class KafkaRecordCodec:
    def encode(
        self,
        message: Message,
        *,
        cluster_id: str,
        topic_id: str,
        consumer_group: str,
    ) -> KafkaRecord:
        topic = message.topic()
        partition = message.partition()
        offset = message.offset()
        key = message.key()
        payload = message.value()

        if (
            message.error() is not None
            or topic is None
            or partition is None
            or offset is None
            or (key is not None and not isinstance(key, bytes))
            or (payload is not None and not isinstance(payload, bytes))
        ):
            raise InvalidKafkaRecordException()

        record = KafkaRecord(
            cluster_id=cluster_id,
            topic_id=topic_id,
            consumer_group=consumer_group,
            topic=topic,
            partition=partition,
            offset=offset,
            key=key,
            payload=payload,
            headers=self._encode_headers(message),
        )
        KafkaRecordValidator.validate(record)

        return record

    def decode(self, record: KafkaRecord) -> Message:
        KafkaRecordValidator.validate(record)

        if not record.headers:
            raise InvalidKafkaHeadersException()

        if not record.headers.startswith(_HEADER_VERSION):
            raise UnsupportedKafkaHeadersVersionException()

        try:
            headers = msgpack.decode(
                memoryview(record.headers)[1:],
                type=list[tuple[str, bytes | None]] | None,
            )
        except DecodeError:
            raise InvalidKafkaHeadersException() from None

        return Message(
            topic=record.topic,
            partition=record.partition,
            offset=record.offset,
            key=record.key,
            value=record.payload,
            headers=list(headers) if headers is not None else None,
        )

    @staticmethod
    def _encode_headers(message: Message) -> bytes:
        try:
            return _HEADER_VERSION + msgpack.encode(native_headers(message))
        except ValueError, TypeError:
            raise InvalidKafkaHeadersException() from None
