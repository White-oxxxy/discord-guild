from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MetricsException(InfraAdaptersException, ABC):
    def __str__(self) -> str:
        return self.message

    @property
    @abstractmethod
    def message(self) -> str:
        return "Metrics export error"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MetricsSnapshotUnavailableException(MetricsException):
    @property
    def message(self) -> str:
        return "Worker metrics snapshot unavailable"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MetricsServerStartException(MetricsException):
    host: str
    port: int

    @property
    def message(self) -> str:
        return f"Cannot start metrics server on {self.host}:{self.port}"
