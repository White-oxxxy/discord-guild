from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class S3Exception(InfraAdaptersException, ABC):
    def __str__(self) -> str:
        return self.message

    @property
    @abstractmethod
    def message(self) -> str:
        return "S3 operation failed"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class S3ConfigurationException(S3Exception):
    @property
    def message(self) -> str:
        return "Invalid S3 configuration"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class S3AccessDeniedException(S3Exception):
    @property
    def message(self) -> str:
        return "S3 access denied"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class S3ObjectNotFoundException(S3Exception):
    @property
    def message(self) -> str:
        return "S3 object not found"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class S3UnavailableException(S3Exception):
    @property
    def message(self) -> str:
        return "S3 unavailable"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class S3InvalidResponseException(S3Exception):
    @property
    def message(self) -> str:
        return "Invalid or incomplete S3 response"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class S3ObjectTooLargeException(S3Exception):
    @property
    def message(self) -> str:
        return "S3 object exceeds the read limit"
