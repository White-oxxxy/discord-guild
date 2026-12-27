from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryOrigin:
    cluster_id: UUID
    database_id: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventorySnapshot:
    origin: InventoryOrigin
    cut: Decimal
