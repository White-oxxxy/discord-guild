from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.aggregates.exception import AggregateException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class GuildHistoryCoverageAggregateException(
    AggregateException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidCheckpointException(GuildHistoryCoverageAggregateException):
    @property
    def message(self) -> str:
        return "History checkpoint cannot move backwards or change its start"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidGapTransitionException(GuildHistoryCoverageAggregateException):
    @property
    def message(self) -> str:
        return "Invalid history gap transition"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class CoverageStreamMismatchException(GuildHistoryCoverageAggregateException):
    @property
    def message(self) -> str:
        return "Event belongs to another coverage stream"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidCoverageEventException(GuildHistoryCoverageAggregateException):
    @property
    def message(self) -> str:
        return "Invalid history coverage event"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidHistoryRangeException(GuildHistoryCoverageAggregateException):
    @property
    def message(self) -> str:
        return "Invalid history range"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class HistoryGapNotFoundException(GuildHistoryCoverageAggregateException):
    @property
    def message(self) -> str:
        return "Unknown history gap"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class CoverageVersionConflictException(GuildHistoryCoverageAggregateException):
    @property
    def message(self) -> str:
        return "Collector coverage versions must be consecutive"
