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
