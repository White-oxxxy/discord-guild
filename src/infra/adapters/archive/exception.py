from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.adapters.exception import InfraAdaptersException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ArchiveException(InfraAdaptersException, ABC):
    def __str__(self) -> str:
        return self.message

    @property
    @abstractmethod
    def message(self) -> str:
        return "Archive operation failed"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class ArchiveConfigurationException(ArchiveException):
    @property
    def message(self) -> str:
        return "Invalid archive configuration"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidInventoryCheckpointException(ArchiveException):
    @property
    def message(self) -> str:
        return "Invalid inventory checkpoint"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryReferenceUnavailableException(ArchiveException):
    @property
    def message(self) -> str:
        return (
            "Inventory comparison requires a source-bound checkpoint and a strong ETag"
        )


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryReferenceMismatchException(ArchiveException):
    @property
    def message(self) -> str:
        return "Inventory comparison does not match the selected checkpoint"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryChecksumMismatchException(ArchiveException):
    part: str

    @property
    def message(self) -> str:
        return f"Checksum mismatch for inventory {self.part}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryReadException(ArchiveException):
    part: str
    reason: InfraAdaptersException

    @property
    def message(self) -> str:
        return f"Failed to read inventory {self.part} ({type(self.reason).__name__})"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryTimeoutException(ArchiveException):
    part: str

    @property
    def message(self) -> str:
        return f"Timed out reading inventory {self.part}"
