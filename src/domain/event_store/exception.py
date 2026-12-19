from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass

from src.domain.exception import DomainException


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class EventStoreException(
    DomainException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Event store exception!"

        return message


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class OptimisticLockException(EventStoreException):
    @property
    def message(self) -> str:
        message = "Aggregate version mismatch: concurrent modification detected"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class EventNotRegisteredException(EventStoreException):
    event_name: str
    version: int

    @property
    def message(self) -> str:
        message = (
            f"Событие '{self.event_name}' с версией {self.version} не зарегистрировано."
        )

        return message


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class StreamNotFoundException(EventStoreException):
    @property
    def message(self) -> str:
        return "Aggregate stream does not exist"


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class InvalidEventBatchException(EventStoreException):
    @property
    def message(self) -> str:
        return "Events must belong to one stream and have consecutive versions"


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class InvalidStreamKeyException(EventStoreException):
    @property
    def message(self) -> str:
        return "Invalid aggregate stream key"


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class CorruptedStreamException(EventStoreException):
    @property
    def message(self) -> str:
        return "Stored events do not match the aggregate stream"
