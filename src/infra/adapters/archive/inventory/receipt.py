from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from src.infra.adapters.archive.inventory.codec import decode_document
from src.infra.adapters.archive.inventory.exception import (
    InvalidInventoryReceiptException,
)
from src.infra.adapters.archive.inventory.origin import InventoryOrigin
from src.infra.adapters.archive.settings import INITIAL_BLOCK_SIZE

RECEIPT_VERSION = 2


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryBaseline:
    directory: Path
    receipt_path: Path


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryVersion:
    cut: Decimal
    size: int
    layout_revision: int
    heads: str
    blocks: str
    stream_origins: str | None = None
    format_version: int = 1
    origin: InventoryOrigin | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryReceipt(InventoryVersion):
    heads_bytes: int
    blocks_bytes: int
    compared_to: InventoryVersion | None = None


def decode_receipt(document: bytes | bytearray) -> InventoryReceipt:
    return decode_document(document, InventoryReceipt, InvalidInventoryReceiptException)


def version_of(receipt: InventoryReceipt) -> InventoryVersion:
    return InventoryVersion(
        cut=receipt.cut,
        size=receipt.size,
        layout_revision=receipt.layout_revision,
        heads=receipt.heads,
        blocks=receipt.blocks,
        stream_origins=receipt.stream_origins,
        format_version=receipt.format_version,
        origin=receipt.origin,
    )


def layout_revision(size: int, previous: InventoryVersion | None) -> int:
    if previous is None:
        return int(size != INITIAL_BLOCK_SIZE)

    return previous.layout_revision + int(size != previous.size)
