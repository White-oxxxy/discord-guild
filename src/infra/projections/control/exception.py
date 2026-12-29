from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.exception import InfraException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ProjectionControlException(InfraException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidProjectionPositionException(ProjectionControlException):
    @property
    def message(self) -> str:
        return "Invalid projection position or checkpoint advancement"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class StaleProjectionCheckpointException(ProjectionControlException):
    @property
    def message(self) -> str:
        return "Projection checkpoint changed or no longer exists"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidProjectionLimitException(ProjectionControlException):
    @property
    def message(self) -> str:
        return "Projection limit must be a positive integer"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidProjectionCursorException(ProjectionControlException):
    @property
    def message(self) -> str:
        return "Invalid projection recovery cursor or group"
