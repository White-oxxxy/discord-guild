from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.command.member.exception import CommandHandlerMemberException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ReviseMemberHistoryCommandHandlerException(
    CommandHandlerMemberException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Member history revision failed"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidRevisionCommandException(ReviseMemberHistoryCommandHandlerException):
    @property
    def message(self) -> str:
        return "Invalid member history revision command"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class RevisionConflictException(ReviseMemberHistoryCommandHandlerException):
    @property
    def message(self) -> str:
        return "Revision conflicts with the recorded member history"
