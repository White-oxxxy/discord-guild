from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.command.directory_sync.exception import (
    CommandHandlerDirectorySyncException,
)


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ObserveGuildDirectorySyncCommandHandlerException(
    CommandHandlerDirectorySyncException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Observe guild directory sync command handler exception!"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidObservationException(ObserveGuildDirectorySyncCommandHandlerException):
    @property
    def message(self) -> str:
        return "Invalid observation"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ObservationIdentityConflictException(
    ObserveGuildDirectorySyncCommandHandlerException
):
    @property
    def message(self) -> str:
        return "Observation conflicts with the recorded directory sync history"
