from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class HistoryAdapterException(InfraAdaptersException, ABC):
    @property
    @abstractmethod
    def message(self) -> str:
        return "History adapter exception!"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidHistoryPositionCountException(HistoryAdapterException):
    @property
    def message(self) -> str:
        return "History position count must be a positive integer"
