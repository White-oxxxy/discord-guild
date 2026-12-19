from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.aggregates.exception import AggregateException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class GuildMemberAuditAggregateException(AggregateException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MemberAuditObservationConflictException(GuildMemberAuditAggregateException):
    @property
    def message(self) -> str:
        return "Conflicting member audit entry"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidMemberAuditEventException(GuildMemberAuditAggregateException):
    @property
    def message(self) -> str:
        return "Invalid member audit event"
