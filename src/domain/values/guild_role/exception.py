from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.values.exception import ValueObjectException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class GuildRoleValueException(ValueObjectException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidRoleKeyException(GuildRoleValueException):
    @property
    def message(self) -> str:
        return "Invalid guild or role identifier"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidRoleDetailsException(GuildRoleValueException):
    @property
    def message(self) -> str:
        return "Invalid Discord role details"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidRoleObservationException(GuildRoleValueException):
    @property
    def message(self) -> str:
        return "Invalid role observation"
