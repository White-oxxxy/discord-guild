from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ConvertorException(
    InfraAdaptersException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Convertor exception!"

    def __str__(self) -> str:
        return self.message
