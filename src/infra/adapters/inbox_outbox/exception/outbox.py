from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass
from uuid import UUID

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class OutboxException(
    InfraAdaptersException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Outbox exception!"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class OutboxMessageAlreadyExistException(OutboxException):
    event_id: UUID

    @property
    def message(self) -> str:
        message = f"Message with event id {self.event_id} already exist!"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class OutboxMessageNotFoundException(OutboxException):
    event_id: UUID

    @property
    def message(self) -> str:
        message = f"Message with event id {self.event_id} not found!"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class OutboxBatchIntegrityException(OutboxException):
    @property
    def message(self) -> str:
        return "Cannot persist the outbox batch due to an integrity constraint"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class OutboxPayloadTooLargeException(OutboxException):
    event_id: UUID
    limit: int

    @property
    def message(self) -> str:
        return f"Outbox event {self.event_id} exceeds the payload limit of {self.limit} bytes"
