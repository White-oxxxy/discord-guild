from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class TaskiqBrokerException(InfraAdaptersException, ABC):
    def __str__(self) -> str:
        return self.message

    @property
    @abstractmethod
    def message(self) -> str:
        return "Taskiq Kafka broker error"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class MissingKafkaTopicsException(TaskiqBrokerException):
    topics: tuple[str, ...]

    @property
    def message(self) -> str:
        return f"Missing or inaccessible Kafka topics: {', '.join(self.topics)}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidSignalTopicException(TaskiqBrokerException):
    @property
    def message(self) -> str:
        return "Expected a configured Taskiq signal topic"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class BrokerClientUnavailableException(TaskiqBrokerException):
    client: str

    @property
    def message(self) -> str:
        return f"Taskiq Kafka {self.client} is not running"
