from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.aggregates.exception import AggregateException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class DiscordProfileAggregateException(AggregateException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ProfileStreamMismatchException(DiscordProfileAggregateException):
    @property
    def message(self) -> str:
        return "Observation belongs to another Discord user"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidProfileEventException(DiscordProfileAggregateException):
    @property
    def message(self) -> str:
        return "Invalid Discord profile event"
