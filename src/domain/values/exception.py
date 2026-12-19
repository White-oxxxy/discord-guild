from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass

from src.domain.exception import DomainException
from src.domain.types import Number


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class ValueObjectException(
    DomainException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Value object exception"

        return message


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class EmptyValueException(ValueObjectException):
    @property
    def message(self) -> str:
        message = "Value cannot be empty!"

        return message


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class InvalidNumberTypeException(ValueObjectException):
    @property
    def message(self) -> str:
        message = "Value must be a number (int, float, Decimal)!"

        return message


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class NumberIsntIntegerException(ValueObjectException):
    current_number: Number

    @property
    def message(self) -> str:
        message = f"Number must be integer! Current number type is {type(self.current_number)}"

        return message


@dataclass(
    frozen=True,
    eq=False,
    slots=True,
)
class NotPositiveNumberException(ValueObjectException):
    value: Number

    @property
    def message(self) -> str:
        message = f"Value must be non-negative! Got {self.value}"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidValueTypeException(ValueObjectException):
    @property
    def message(self) -> str:
        return "Unexpected value type"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidUuidException(ValueObjectException):
    @property
    def message(self) -> str:
        return "Expected a non-empty UUID"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidTimestampException(ValueObjectException):
    @property
    def message(self) -> str:
        return "Expected a UTC timestamp"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidPositionException(ValueObjectException):
    @property
    def message(self) -> str:
        return "Invalid stream position or revision"
