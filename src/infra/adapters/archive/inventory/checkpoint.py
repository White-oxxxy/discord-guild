from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from uuid import UUID

import msgspec

from src.infra.adapters.archive.exception import InvalidInventoryCheckpointException
from src.infra.adapters.archive.inventory.codec import decode_document
from src.infra.adapters.archive.inventory.origin import InventoryOrigin

CHECKPOINT_VERSION = 5


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CleanupWindow:
    open_epoch: int
    protected: UUID
    delete_after: datetime | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryCheckpoint:
    generation: UUID
    cut: Decimal
    size: int
    heads: str
    blocks: str
    format_version: int = 1
    layout_revision: int = 0
    scope: str | None = None
    upload_epoch: int = 0
    cleanup: CleanupWindow | None = None
    last_full_cut: Decimal | None = None
    writer_id: UUID | None = None
    heartbeat_id: UUID | None = None
    origin: InventoryOrigin | None = None
    stream_origins: str | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryReference:
    checkpoint: InventoryCheckpoint
    etag: str | None
    version_id: str | None


def decode_checkpoint(document: bytes | bytearray) -> InventoryCheckpoint:
    return decode_document(
        document, InventoryCheckpoint, InvalidInventoryCheckpointException
    )


def inventory_scope(bucket: str, checkpoint_bucket: str, checkpoint_key: str) -> str:
    paths = (f"/{bucket}/", f"/{checkpoint_bucket}/{checkpoint_key}")

    return sha256(msgspec.json.encode(paths)).hexdigest()


def inventory_directory(checkpoint: InventoryCheckpoint) -> str:
    if checkpoint.scope is None:
        return f"inventory/{checkpoint.generation}"

    prefix = f"inventory/v1/{checkpoint.scope}/{checkpoint.upload_epoch:020d}"

    return f"{prefix}/{checkpoint.generation}"
