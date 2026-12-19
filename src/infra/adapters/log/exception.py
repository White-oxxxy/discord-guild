from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class LoggingException(InfraAdaptersException):
    def __str__(self) -> str:
        return self.message

    @property
    def message(self) -> str:
        return "Logging operation failed"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class LoggingConfigurationException(LoggingException):
    @property
    def message(self) -> str:
        return "Invalid logging level or format"
