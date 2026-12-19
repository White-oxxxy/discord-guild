from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.command.exception import CommandHandlerException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class CommandHandlerRoleException(
    CommandHandlerException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Role command handler exception!"
