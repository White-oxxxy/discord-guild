from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.exception import AppException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ApplicationException(
    AppException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Application exception!"

        return message
