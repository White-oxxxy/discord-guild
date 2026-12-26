from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class QuarantineException(InfraAdaptersException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class QuarantineSourceException(QuarantineException):
    @property
    def message(self) -> str:
        return "Missing Kafka cluster or topic identity"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class QuarantinePendingException(QuarantineException):
    @property
    def message(self) -> str:
        return "Kafka record is awaiting confirmed Inbox admission"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class QuarantineConflictException(QuarantineException):
    @property
    def message(self) -> str:
        return "Conflicting Kafka record at the same source position"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidQuarantineRegistrationException(QuarantineException):
    @property
    def message(self) -> str:
        return "Invalid Kafka quarantine registration"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class StaleQuarantineEntryException(QuarantineException):
    @property
    def message(self) -> str:
        return "Quarantine entry changed or no longer exists"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidQuarantineTransitionException(QuarantineException):
    @property
    def message(self) -> str:
        return "Invalid quarantine state transition"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class QuarantineAdmissionException(QuarantineException):
    @property
    def message(self) -> str:
        return "Matching Inbox message or required deliveries missing"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class StaleBarrierRevisionException(QuarantineException):
    @property
    def message(self) -> str:
        return "Inbox barrier revision changed during delivery or registration"
