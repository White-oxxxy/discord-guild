from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass

from src.domain.exception import DomainException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class AggregateException(
    DomainException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Aggregate exception"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class AggregateAlreadyExistException(AggregateException):
    @property
    def message(self) -> str:
        message = "Aggregate already exist!"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class RehydrateFromEmptyStreamException(AggregateException):
    @property
    def message(self) -> str:
        message = "Cannot rehydrate an empty stream"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidFisrtEventVersionException(AggregateException):
    @property
    def message(self) -> str:
        message = "Invalid first event version!"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class DifferentAggregatesEventsInStreamException(AggregateException):
    @property
    def message(self) -> str:
        message = "Events from different streams"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class EventsVersionArentConsecutiveException(AggregateException):
    @property
    def message(self) -> str:
        message = "Event versions are not consecutive"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidEventException(AggregateException):
    @property
    def message(self) -> str:
        return "Invalid domain event"
