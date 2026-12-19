from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.values.exception import ValueObjectException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class GuildHistoryCoverageValueException(
    ValueObjectException,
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
class InvalidCoverageKeyException(GuildHistoryCoverageValueException):
    @property
    def message(self) -> str:
        return "Invalid history coverage key"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidCoverageWindowException(GuildHistoryCoverageValueException):
    @property
    def message(self) -> str:
        return "Reversed coverage window"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidGapIntervalException(GuildHistoryCoverageValueException):
    @property
    def message(self) -> str:
        return "Empty or reversed gap interval"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidGapDetailsException(GuildHistoryCoverageValueException):
    @property
    def message(self) -> str:
        return "Missing gap reason or status"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidGapResumptionException(GuildHistoryCoverageValueException):
    @property
    def message(self) -> str:
        return "Collection resumed before the gap"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidRemainingIntervalsException(GuildHistoryCoverageValueException):
    @property
    def message(self) -> str:
        return "Expected an ordered tuple of non-overlapping unresolved intervals within the gap"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class IncompleteRestorationException(GuildHistoryCoverageValueException):
    @property
    def message(self) -> str:
        return "A restored gap requires a resumption time and no remaining intervals"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MissingOpenIntervalException(GuildHistoryCoverageValueException):
    @property
    def message(self) -> str:
        return "An ongoing interruption requires an open interval"
