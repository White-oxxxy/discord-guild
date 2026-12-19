from abc import (
    ABC,
    abstractmethod,
)
from dataclasses import dataclass

from src.infra.exception import InfraException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InfraAdaptersException(
    InfraException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Infra adapter's exception!"

        return message
