from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.aggregates.exception import AggregateException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MemberReconciliationAggregateException(AggregateException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidReconciliationEventException(MemberReconciliationAggregateException):
    @property
    def message(self) -> str:
        return "Invalid member reconciliation event or transition"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ReconciliationConflictException(MemberReconciliationAggregateException):
    @property
    def message(self) -> str:
        return "Event conflicts with the recorded member reconciliation"
