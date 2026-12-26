import logging
import struct
from dataclasses import dataclass, field, fields
from functools import cache
from io import BytesIO
from typing import cast

from adaptix.load_error import LoadError
from confluent_kafka.schema_registry import (
    AsyncSchemaRegistryClient,
    dual_schema_id_deserializer,
    topic_record_subject_name_strategy,
)
from confluent_kafka.schema_registry.error import OAuthTokenError, SchemaRegistryError
from confluent_kafka.schema_registry.protobuf import (
    AsyncProtobufDeserializer,
    AsyncProtobufDeserializerBuilder,
    AsyncProtobufSerializer,
    AsyncProtobufSerializerBuilder,
)
from confluent_kafka.schema_registry.serde import SchemaId
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    SerializationError,
)
from google.protobuf.message import DecodeError, Message
from httpx2 import TransportError

from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.message_broker.exception import (
    EventDeserializationException,
    EventSerializationException,
    InvalidKafkaRecordException,
    SchemaCompatibilityException,
    SchemaNotFoundException,
    SchemaRegistrationException,
    SchemaRegistryException,
    SchemaRegistryRequestException,
    SchemaRegistryUnavailableException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.convertor import (
    IntegrationEventConvertor,
)
from src.infra.adapters.message_broker.protobuf.convertor import ProtobufEventConvertor

logger = logging.getLogger(__name__)

_METADATA = (
    "event_id",
    "event_type",
    "event_version",
    "aggregate_id",
    "aggregate_type",
    "accurate_at",
    "source_context",
)


def _read_schema_id(
    payload: bytes, context: SerializationContext | None, schema_id: SchemaId
) -> BytesIO:
    try:
        return dual_schema_id_deserializer(payload, context, schema_id)
    except (SerializationError, EOFError, ValueError, struct.error):
        raise InvalidKafkaRecordException() from None


@cache
def _contract_version(event_type: type[BaseIntegrationEvent]) -> int:
    version = next(
        item.default for item in fields(event_type) if item.name == "event_version"
    )

    if type(version) is not int or version < 1:
        raise SerializationError("Invalid contract version")

    return version


def _registry_exception(
    err: Exception,
    topic: str,
    event_name: str,
    *,
    fallback: type[SchemaRegistryException],
    registering: bool = False,
) -> SchemaRegistryException:
    if isinstance(err, SchemaRegistryError):
        status = err.http_status_code
        exception: type[SchemaRegistryException]

        if status == 404:
            exception = SchemaNotFoundException

        elif status == 409:
            exception = SchemaCompatibilityException

        elif status in (408, 429) or status >= 500:
            exception = SchemaRegistryUnavailableException

        elif registering and status not in (401, 403):
            exception = SchemaRegistrationException

        else:
            exception = SchemaRegistryRequestException

        return exception(
            topic=topic,
            event_name=event_name,
            http_status_code=status,
            error_code=err.error_code,
        )

    if isinstance(err, (TransportError, ConnectionError, TimeoutError)):
        return SchemaRegistryUnavailableException(topic=topic, event_name=event_name)

    if isinstance(err, OAuthTokenError):
        return SchemaRegistryRequestException(
            topic=topic,
            event_name=event_name,
            http_status_code=err.status_code,
        )

    return fallback(topic=topic, event_name=event_name)


@dataclass
class SchemaRegistryCodec:
    client: AsyncSchemaRegistryClient
    auto_register: bool = False
    _serializers: dict[type[Message], AsyncProtobufSerializer] = field(
        default_factory=dict, init=False
    )
    _deserializers: dict[type[Message], AsyncProtobufDeserializer] = field(
        default_factory=dict, init=False
    )

    async def _get_serializer(
        self, message_type: type[Message]
    ) -> AsyncProtobufSerializer:
        if message_type not in self._serializers:
            builder = AsyncProtobufSerializerBuilder(
                schema_registry_client=self.client,
                message_type=cast(Message, message_type),
                serializer_config={
                    "subject.name.strategy": topic_record_subject_name_strategy,
                    "auto.register.schemas": self.auto_register,
                },
            )
            self._serializers[message_type], _ = await builder.build({}, is_key=False)

        return self._serializers[message_type]

    async def _get_deserializer(
        self, message_type: type[Message]
    ) -> AsyncProtobufDeserializer:
        if message_type not in self._deserializers:
            builder = AsyncProtobufDeserializerBuilder(
                schema_registry_client=self.client,
                message_type=cast(Message, message_type),
                deserializer_config={
                    "subject.name.strategy": topic_record_subject_name_strategy,
                    "schema.id.deserializer": _read_schema_id,
                },
            )
            self._deserializers[message_type], _ = await builder.build({}, is_key=False)

        return self._deserializers[message_type]

    async def encode(
        self,
        topic: str,
        event: BaseIntegrationEvent,
    ) -> bytes:
        with event_log_context(
            event,
            operation="schema_registry.encode",
            topic=topic,
        ):
            try:
                if type(
                    event.event_version
                ) is not int or event.event_version != _contract_version(type(event)):
                    raise SerializationError("Unexpected contract version")

                message = ProtobufEventConvertor.to_message(event)
                serializer = await self._get_serializer(type(message))
                data = await serializer(
                    message, SerializationContext(topic, MessageField.VALUE)
                )

                if data is None:
                    raise SerializationError("Expected an integration event")

            except Exception as err:
                error = _registry_exception(
                    err=err,
                    topic=topic,
                    event_name=type(event).__name__,
                    fallback=EventSerializationException,
                    registering=self.auto_register,
                )

                logger.error(
                    msg="Schema Registry: failed to encode event",
                    extra={
                        "topic": topic,
                        "event_id": event.event_id,
                        "event_name": type(event).__name__,
                        "error_type": type(error).__name__,
                        "error_code": error.error_code,
                        "log_type": LogType.DEV,
                    },
                )

                raise error from err

            else:
                logger.debug(
                    msg="Schema Registry: event encoded",
                    extra={
                        "topic": topic,
                        "event_id": event.event_id,
                        "event_name": type(event).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                return data

    async def decode[T: BaseIntegrationEvent](
        self,
        topic: str,
        data: bytes,
        event_type: type[T],
    ) -> T:
        with LogContext(
            operation="schema_registry.decode",
            topic=topic,
            event_name=event_type.__name__,
        ):
            try:
                version = _contract_version(event_type)
                message_type = ProtobufEventConvertor.message_type(event_type, version)
                deserializer = await self._get_deserializer(message_type)
                message = cast(
                    object,
                    await deserializer(
                        data, SerializationContext(topic, MessageField.VALUE)
                    ),
                )

                if not isinstance(message, Message) or not all(
                    message.HasField(name) for name in _METADATA
                ):
                    raise InvalidKafkaRecordException()

                payload = ProtobufEventConvertor.to_dict(message)

                if payload["event_version"] != version:
                    raise InvalidKafkaRecordException()

                try:
                    event: T = IntegrationEventConvertor.from_dict(payload, event_type)
                except LoadError:
                    raise InvalidKafkaRecordException() from None

            except InvalidKafkaRecordException:
                raise

            except Exception as err:
                if isinstance(err, SerializationError) and isinstance(
                    err.__context__, DecodeError
                ):
                    raise InvalidKafkaRecordException() from None

                error = _registry_exception(
                    err=err,
                    topic=topic,
                    event_name=event_type.__name__,
                    fallback=EventDeserializationException,
                )

                logger.error(
                    msg="Schema Registry: failed to decode event",
                    extra={
                        "topic": topic,
                        "event_name": event_type.__name__,
                        "error_type": type(error).__name__,
                        "error_code": error.error_code,
                        "log_type": LogType.DEV,
                    },
                )

                raise error from err

            else:
                with event_log_context(event):
                    logger.debug(
                        msg="Schema Registry: event decoded",
                        extra={
                            "topic": topic,
                            "event_id": event.event_id,
                            "event_name": event_type.__name__,
                            "log_type": LogType.DEV,
                        },
                    )

                return event
