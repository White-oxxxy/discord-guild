from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.command.member.exception import CommandHandlerMemberException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ObserveGuildMemberCommandHandlerException(
    CommandHandlerMemberException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Observe guild member command handler exception!"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidObservationException(ObserveGuildMemberCommandHandlerException):
    @property
    def message(self) -> str:
        return "Invalid observation"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ObservationIdentityConflictException(ObserveGuildMemberCommandHandlerException):
    @property
    def message(self) -> str:
        return "Observation conflicts with the recorded membership"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MissingMemberTransitionException(ObservationIdentityConflictException):
    @property
    def message(self) -> str:
        return "A preceding membership transition is missing"
