from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class AppException(
    Exception,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "App exception!"

        return message
