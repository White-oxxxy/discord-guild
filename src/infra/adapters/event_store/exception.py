from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class EventStoreImplException(
    InfraAdaptersException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Event store impl exception!"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class EventStoreIntegrityException(EventStoreImplException):
    @property
    def message(self) -> str:
        return "Cannot append events due to a database integrity constraint"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidSequenceCountException(EventStoreImplException):
    @property
    def message(self) -> str:
        return "Sequence count must be a positive integer"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidSequencePageLimitException(EventStoreImplException):
    @property
    def message(self) -> str:
        return "Sequence page limit must be a positive integer"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class SequenceGapException(EventStoreImplException):
    sequence_name: str
    sequence_key: str
    position: int

    @property
    def message(self) -> str:
        return f"Missing entry in {self.sequence_name} at position {self.position}"
