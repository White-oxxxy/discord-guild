from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.aggregates.exception import AggregateException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class GuildRoleAggregateException(AggregateException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class RoleStreamMismatchException(GuildRoleAggregateException):
    @property
    def message(self) -> str:
        return "Observation belongs to another guild or role"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class RoleObservationConflictException(GuildRoleAggregateException):
    @property
    def message(self) -> str:
        return "Role observation conflicts with the recorded history"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidRoleEventException(GuildRoleAggregateException):
    @property
    def message(self) -> str:
        return "Invalid guild role transition"
