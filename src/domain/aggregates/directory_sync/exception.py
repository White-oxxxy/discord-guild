from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.aggregates.exception import AggregateException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class GuildDirectorySyncAggregateException(AggregateException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class DirectorySyncObservationConflictException(GuildDirectorySyncAggregateException):
    @property
    def message(self) -> str:
        return "Conflicting directory sync boundary"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidDirectorySyncEventException(GuildDirectorySyncAggregateException):
    @property
    def message(self) -> str:
        return "Invalid directory sync event"
