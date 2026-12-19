from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.values.exception import ValueObjectException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ProfileValueException(ValueObjectException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidProfileObservationException(ProfileValueException):
    @property
    def message(self) -> str:
        return "Invalid profile observation"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidProfileFieldsException(ProfileValueException):
    @property
    def message(self) -> str:
        return "A profile must contain at least one field and all values must be valid"
