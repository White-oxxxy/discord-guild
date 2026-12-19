from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.aggregates.exception import AggregateException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class GuildMemberAggregateException(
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
class MemberObservationConflictException(GuildMemberAggregateException):
    @property
    def message(self) -> str:
        return "Conflicting member observation or position"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MembershipConflictException(GuildMemberAggregateException):
    @property
    def message(self) -> str:
        return "Invalid or ambiguous membership period"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidRoleChangeException(GuildMemberAggregateException):
    @property
    def message(self) -> str:
        return "Invalid member role transition"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidFactRevisionException(GuildMemberAggregateException):
    @property
    def message(self) -> str:
        return "Invalid member fact revision"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MemberStreamMismatchException(GuildMemberAggregateException):
    @property
    def message(self) -> str:
        return "Observation belongs to another guild member"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidMemberEventException(GuildMemberAggregateException):
    @property
    def message(self) -> str:
        return "Invalid guild member event"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidMemberPresenceException(GuildMemberAggregateException):
    @property
    def message(self) -> str:
        return "Invalid member presence observation"
