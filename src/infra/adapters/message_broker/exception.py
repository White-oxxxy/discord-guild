from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass
from uuid import UUID

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MessageBrokerException(
    InfraAdaptersException,
    ABC,
):
    def __str__(self) -> str:
        return self.message

    @property
    @abstractmethod
    def message(self) -> str:
        message = "Message broker exception!"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class IncorrectMessageBodyException(MessageBrokerException):
    @property
    def message(self) -> str:
        message = (
            "Expected bytes or an integration event with Schema Registry configured"
        )

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MessagePublishException(MessageBrokerException):
    message_id: UUID
    topic: str

    @property
    def message(self) -> str:
        return f"Failed to publish message {self.message_id} to {self.topic}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class SchemaRegistryException(MessageBrokerException, ABC):
    topic: str
    event_name: str
    http_status_code: int | None = None
    error_code: int | None = None


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class SchemaRegistrationException(SchemaRegistryException):
    @property
    def message(self) -> str:
        return f"Failed to register schema for {self.event_name} in {self.topic}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class SchemaNotFoundException(SchemaRegistryException):
    @property
    def message(self) -> str:
        return f"Schema not found for {self.event_name} in {self.topic}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class SchemaCompatibilityException(SchemaRegistryException):
    @property
    def message(self) -> str:
        return f"Incompatible schema for {self.event_name} in {self.topic}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class SchemaRegistryUnavailableException(SchemaRegistryException):
    @property
    def message(self) -> str:
        return f"Schema Registry unavailable for {self.event_name} in {self.topic}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class SchemaRegistryRequestException(SchemaRegistryException):
    @property
    def message(self) -> str:
        return f"Schema Registry request failed for {self.event_name} in {self.topic}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class EventSerializationException(SchemaRegistryException):
    @property
    def message(self) -> str:
        return f"Failed to serialize event for {self.event_name} in {self.topic}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class EventDeserializationException(SchemaRegistryException):
    @property
    def message(self) -> str:
        return f"Failed to deserialize event for {self.event_name} in {self.topic}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidKafkaRecordException(MessageBrokerException):
    @property
    def message(self) -> str:
        return "Invalid Kafka event metadata or route"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidKafkaHeadersException(MessageBrokerException):
    @property
    def message(self) -> str:
        return "Invalid Kafka record headers"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class UnsupportedKafkaHeadersVersionException(MessageBrokerException):
    @property
    def message(self) -> str:
        return "Unsupported Kafka header encoding version"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class KafkaTopologyMismatchException(MessageBrokerException):
    @property
    def message(self) -> str:
        return "Kafka routes or broker identity do not match the configured topology"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class KafkaMetadataUnavailableException(MessageBrokerException):
    @property
    def message(self) -> str:
        return "Cannot verify Kafka broker metadata"
