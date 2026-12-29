from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.infra.adapters.archive.inventory.checkpoint import InventoryCheckpoint
from src.infra.adapters.archive.inventory.origin import InventoryOrigin
from src.infra.adapters.archive.inventory.receipt import InventoryReceipt


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ArchiveLocation:
    endpoint: str
    owner: str
    bucket: str
    checkpoint_bucket: str
    checkpoint_key: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class PinnedFile:
    version_id: str
    digest: str
    size: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class LegacyInventory:
    location: ArchiveLocation
    generation: UUID
    version_id: str
    etag: str
    digest: str
    heads: PinnedFile
    blocks: PinnedFile


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryBinding:
    environment: str
    release: str
    archive_id: UUID
    expires_at: datetime
    origin: InventoryOrigin
    schema_version: str
    schema_digest: str
    target: ArchiveLocation
    active_release: str | None = None
    previous: LegacyInventory | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryPlan:
    operation_id: UUID
    binding: InventoryBinding
    receipt: InventoryReceipt
    checkpoint: InventoryCheckpoint
    checkpoint_bytes: bytes
    format_version: int = 1
