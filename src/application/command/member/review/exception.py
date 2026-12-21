from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.command.member.exception import CommandHandlerMemberException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MemberReviewCommandHandlerException(CommandHandlerMemberException, ABC):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Member reconciliation failed"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidMemberReviewCommandException(MemberReviewCommandHandlerException):
    @property
    def message(self) -> str:
        return "Invalid member reconciliation command"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MemberReviewConflictException(MemberReviewCommandHandlerException):
    @property
    def message(self) -> str:
        return "Member reconciliation conflicts with the recorded history"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ManualMemberReviewRequiredException(MemberReviewCommandHandlerException):
    @property
    def message(self) -> str:
        return "Member reconciliation requires manual review"
