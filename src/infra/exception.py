from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass

from src.exception import AppException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InfraException(
    AppException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Infra exception!"

        return message


class ConfigError(ValueError):
    pass
