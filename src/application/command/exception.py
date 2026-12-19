from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.exception import ApplicationException


@dataclass(frozen=True, slots=True, eq=False)
class CommandHandlerException(
    ApplicationException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Command handler exception!"

        return message
