from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.values.exception import ValueObjectException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class DirectorySyncValueException(ValueObjectException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidDirectorySyncObservationException(DirectorySyncValueException):
    @property
    def message(self) -> str:
        return "Invalid directory sync observation"
