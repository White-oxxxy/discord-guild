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
class InboxException(
    InfraAdaptersException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Inbox exception!"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InboxMessageAlreadyExistException(InboxException):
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
class InboxMessageNotFoundException(InboxException):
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
class InboxMessageRejectedException(InboxException):
    event_id: UUID
    retry_key: str | None = None

    @property
    def message(self) -> str:
        return f"Inbox message {self.event_id} rejected"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InboxMessageConflictException(InboxException):
    event_id: UUID

    @property
    def message(self) -> str:
        return f"Conflicting content for inbox event {self.event_id}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidInboxCandidateBatchException(InboxException):
    @property
    def message(self) -> str:
        return "Invalid Inbox candidate batch or subscription"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InboxClaimTimeoutException(InboxException):
    @property
    def message(self) -> str:
        return "Inbox candidate statement timed out"
