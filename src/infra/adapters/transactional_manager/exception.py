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
class TransactionalManagerException(
    InfraAdaptersException,
    ABC,
):
    @property
    @abstractmethod
    def message(self) -> str:
        message = "Transactional manager exception!"

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class TransactionalManagerCommitException(TransactionalManagerException):
    @property
    def message(self) -> str:
        message = "Database query failed. Commit failed."

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class TransactionalManagerFlushException(TransactionalManagerCommitException):
    @property
    def message(self) -> str:
        message = "Database query failed. Flush failed."

        return message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class TransactionalManagerIntegrityError(TransactionalManagerException):
    @property
    def message(self) -> str:
        message = "Database constraint violation."

        return message
