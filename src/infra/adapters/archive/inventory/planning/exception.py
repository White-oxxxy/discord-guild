from dataclasses import dataclass

from src.infra.adapters.archive.exception import ArchiveException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InventoryPlanRejectedException(ArchiveException):
    reason: str

    @property
    def message(self) -> str:
        return f"Cannot prepare inventory plan ({self.reason})"
