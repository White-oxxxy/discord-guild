from dataclasses import dataclass
from uuid import UUID

from confluent_kafka import Message

from src.infra.adapters.message_broker.exception import InvalidKafkaHeadersException

_REQUIRED = frozenset({"source_context", "event_type", "event_version", "event_id"})


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CollectorHeaders:
    source_context: str
    event_type: str
    event_version: int
    event_id: UUID


def native_headers(message: Message) -> list[tuple[str, bytes | str | None]] | None:
    try:
        headers = message.headers()
    except UnicodeError:
        raise InvalidKafkaHeadersException() from None

    if headers is None:
        return None

    if not isinstance(headers, list):
        raise InvalidKafkaHeadersException()

    for item in headers:
        if not isinstance(item, tuple) or len(item) != 2:
            raise InvalidKafkaHeadersException()

        name, value = item
        if not isinstance(name, str) or (
            value is not None and not isinstance(value, bytes)
        ):
            raise InvalidKafkaHeadersException()

    return headers


class CollectorHeadersValidator:
    @staticmethod
    def validate(message: Message) -> CollectorHeaders:
        values: dict[str, str] = {}

        for name, value in native_headers(message) or ():
            if name not in _REQUIRED:
                continue

            if name in values or not isinstance(value, bytes):
                raise InvalidKafkaHeadersException()

            try:
                values[name] = value.decode("utf-8")
            except UnicodeDecodeError:
                raise InvalidKafkaHeadersException() from None

        if (
            values.keys() != _REQUIRED
            or values["source_context"] != "Collector"
            or values["event_version"] != "1"
            or not values["event_type"].strip()
        ):
            raise InvalidKafkaHeadersException()

        try:
            event_id = UUID(values["event_id"])
        except ValueError:
            raise InvalidKafkaHeadersException() from None

        if str(event_id) != values["event_id"]:
            raise InvalidKafkaHeadersException()

        return CollectorHeaders(
            source_context=values["source_context"],
            event_type=values["event_type"],
            event_version=1,
            event_id=event_id,
        )
