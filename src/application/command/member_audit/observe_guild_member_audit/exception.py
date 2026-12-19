from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.command.member_audit.exception import (
    CommandHandlerMemberAuditException,
)


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ObserveGuildMemberAuditCommandHandlerException(
    CommandHandlerMemberAuditException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Observe guild member audit command handler exception!"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidObservationException(ObserveGuildMemberAuditCommandHandlerException):
    @property
    def message(self) -> str:
        return "Invalid observation"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ObservationIdentityConflictException(
    ObserveGuildMemberAuditCommandHandlerException
):
    @property
    def message(self) -> str:
        return "Observation conflicts with the recorded member audit history"
