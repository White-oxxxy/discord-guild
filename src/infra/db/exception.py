from dataclasses import dataclass
from uuid import UUID

from src.infra.exception import InfraException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class DatabaseException(InfraException):
    @property
    def message(self) -> str:
        return "Database operation failed"

    def __str__(self) -> str:
        return self.message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ModelConversionException(DatabaseException):
    @property
    def message(self) -> str:
        return "Cannot convert database model"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class DomainEventConversionException(ModelConversionException):
    event_id: UUID

    @property
    def message(self) -> str:
        return f"Cannot convert domain event {self.event_id}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class DatabaseConnectionTimeoutException(DatabaseException, TimeoutError):
    @property
    def message(self) -> str:
        return "Database connection timed out"
