from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.command.coverage.exception import CommandHandlerCoverageException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ObserveCoverageCommandHandlerException(
    CommandHandlerCoverageException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Observe coverage command handler exception!"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidCoverageException(ObserveCoverageCommandHandlerException):
    @property
    def message(self) -> str:
        return "Invalid coverage checkpoint"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class CoverageConflictException(ObserveCoverageCommandHandlerException):
    @property
    def message(self) -> str:
        return "Coverage conflicts with the recorded history"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MissingCoverageVersionException(CoverageConflictException):
    version: int

    @property
    def message(self) -> str:
        return "A preceding coverage version is missing"
