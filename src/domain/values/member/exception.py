from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.domain.values.exception import ValueObjectException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class GuildMemberValueException(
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
class InvalidMemberKeyException(GuildMemberValueException):
    @property
    def message(self) -> str:
        return "Invalid member key"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidMemberRolesException(GuildMemberValueException):
    @property
    def message(self) -> str:
        return "Invalid role set"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidObservationOriginException(GuildMemberValueException):
    @property
    def message(self) -> str:
        return "Missing observation origin"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidObservationBoundsException(GuildMemberValueException):
    @property
    def message(self) -> str:
        return "Reversed observation bounds"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidAuditEntryException(GuildMemberValueException):
    @property
    def message(self) -> str:
        return "Invalid member audit entry"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidRevisionProposalException(GuildMemberValueException):
    @property
    def message(self) -> str:
        return "Invalid member history revision proposal"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidJoinEvidenceException(GuildMemberValueException):
    @property
    def message(self) -> str:
        return "Invalid evidence of member join time"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidMemberTimeSupportException(GuildMemberValueException):
    @property
    def message(self) -> str:
        return "Invalid supporting facts for member time"
