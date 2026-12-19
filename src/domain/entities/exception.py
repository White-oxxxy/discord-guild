from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass

from src.domain.exception import DomainException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class EntityException(
    DomainException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Entity exception"

        return message
