from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.command.role.exception import CommandHandlerRoleException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ObserveGuildRoleCommandHandlerException(
    CommandHandlerRoleException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Observe guild role command handler exception!"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidObservationException(ObserveGuildRoleCommandHandlerException):
    @property
    def message(self) -> str:
        return "Invalid observation"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ObservationIdentityConflictException(ObserveGuildRoleCommandHandlerException):
    @property
    def message(self) -> str:
        return "Observation conflicts with the recorded role history"
