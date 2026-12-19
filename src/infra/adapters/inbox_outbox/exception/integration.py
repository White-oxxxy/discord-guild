from dataclasses import dataclass
from uuid import UUID

from src.infra.adapters.inbox_outbox.exception.convertor import ConvertorException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class IntegrationEventNotRegisteredException(ConvertorException):
    event_name: str

    @property
    def message(self) -> str:
        return f"Integration event {self.event_name} is not registered"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class IntegrationEventConversionException(ConvertorException):
    event_id: UUID

    @property
    def message(self) -> str:
        return f"Cannot convert event {self.event_id}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class IntegrationEventAlreadyRegisteredException(ConvertorException):
    event_name: str

    @property
    def message(self) -> str:
        return f"Conflicting registration for {self.event_name}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidIntegrationEventContractException(ConvertorException):
    event_name: str

    @property
    def message(self) -> str:
        return (
            f"Invalid source_context, event_type or event_version for {self.event_name}"
        )
