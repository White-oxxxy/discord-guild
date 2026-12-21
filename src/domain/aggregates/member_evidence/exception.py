from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.aggregates.exception import AggregateException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MemberEvidenceAggregateException(AggregateException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidMemberEvidenceEventException(MemberEvidenceAggregateException):
    @property
    def message(self) -> str:
        return "Invalid member evidence event or transition"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MemberEvidenceConflictException(MemberEvidenceAggregateException):
    @property
    def message(self) -> str:
        return "Event conflicts with the recorded member evidence"
