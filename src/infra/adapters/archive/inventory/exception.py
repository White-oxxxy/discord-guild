from abc import ABC, abstractmethod
from dataclasses import dataclass
from decimal import Decimal

from src.infra.adapters.archive.exception import ArchiveException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryCleanupException(ArchiveException):
    @property
    def message(self) -> str:
        return "Cannot scan the inventory staging directory"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryBuildException(ArchiveException, ABC):
    @property
    @abstractmethod
    def message(self) -> str:
        return "Cannot build inventory"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidInventoryCutException(InventoryBuildException):
    @property
    def message(self) -> str:
        return "Invalid inventory cut"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryCutExpiredException(InventoryBuildException):
    cut: Decimal

    @property
    def message(self) -> str:
        return f"Inventory cut {self.cut} is below the GC threshold"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventorySourceException(InventoryBuildException):
    @property
    def message(self) -> str:
        return "Cannot read the Event Store snapshot"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryOriginMismatchException(InventoryBuildException):
    @property
    def message(self) -> str:
        return "Inventory source cluster or database changed"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryHistoryGapException(InventoryBuildException):
    table: str

    @property
    def message(self) -> str:
        return f"Inconsistent position in {self.table}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryLimitExceededException(InventoryBuildException):
    part: str

    @property
    def message(self) -> str:
        return f"Inventory {self.part} exceeds the configured limit"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryDestinationExistsException(InventoryBuildException):
    @property
    def message(self) -> str:
        return "Inventory destination already exists"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryFileException(InventoryBuildException):
    @property
    def message(self) -> str:
        return "Cannot write the inventory files"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryDiskFullException(InventoryFileException):
    @property
    def message(self) -> str:
        return "Not enough space to write the inventory files"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryPublicationUnconfirmedException(InventoryFileException):
    @property
    def message(self) -> str:
        return "Inventory directory created. Cannot confirm durable publication"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryBuildTimeoutException(InventoryBuildException):
    @property
    def message(self) -> str:
        return "Inventory build timed out"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidInventoryReceiptException(InventoryBuildException):
    @property
    def message(self) -> str:
        return "Invalid previous inventory receipt"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryBaselineReadException(InventoryBuildException):
    part: str

    @property
    def message(self) -> str:
        return f"Cannot read the previous inventory {self.part}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryComparisonException(InventoryBuildException):
    part: str

    @property
    def message(self) -> str:
        return f"Inventory comparison failed for {self.part}"
