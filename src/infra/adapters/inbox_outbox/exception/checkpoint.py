from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class KafkaCheckpointException(InfraAdaptersException, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidKafkaCheckpointException(KafkaCheckpointException):
    @property
    def message(self) -> str:
        return "Invalid Kafka checkpoint source, position or ownership epoch"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class StaleKafkaCheckpointException(KafkaCheckpointException):
    @property
    def message(self) -> str:
        return "Kafka checkpoint position or ownership has changed"
