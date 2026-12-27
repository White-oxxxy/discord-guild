import asyncio
from decimal import Decimal
from hashlib import sha256
from io import BytesIO
from unittest.mock import AsyncMock
from uuid import UUID

from aiobotocore.response import StreamingBody
from types_aiobotocore_s3.client import S3Client

from src.infra.adapters.archive.inventory.checkpoint import InventoryCheckpoint
from src.infra.adapters.archive.inventory.reader import InventoryReader
from src.infra.adapters.archive.inventory.receipt import InventoryReceipt
from src.infra.adapters.archive.inventory.validator import InventoryCheckpointValidator
from src.infra.adapters.archive.settings import ArchiveSettings
from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter
from tests.factories.inventory_builder import ORIGIN
from tests.factories.inventory_checkpoint import Checkpoint

SCOPE = "7181fd6b0e5d9dbace7f308a64372b2a29614c8c9a19d4033573ab4fa18ec80e"
HEADS = b"stream heads"
BLOCKS = b"stable block hashes"


def archive_checkpoint(version: int = 1) -> Checkpoint:
    return Checkpoint(
        generation=UUID(int=1),
        cut=Decimal("1798378576798123456.0000000001"),
        size=16 if version == 2 else 32,
        heads=sha256(HEADS).hexdigest(),
        blocks=sha256(BLOCKS).hexdigest(),
        format_version=version,
        layout_revision=1 if version == 2 else 0,
        scope=SCOPE,
        last_full_cut=Decimal("1798378576798123456.0000000000"),
        writer_id=UUID(int=2) if version >= 3 else None,
        heartbeat_id=UUID(int=3) if version == 4 else None,
    )


def archive_receipt() -> InventoryReceipt:
    return InventoryReceipt(
        format_version=2,
        origin=ORIGIN,
        cut=Decimal("1798378576798123456.0000000001"),
        size=32,
        layout_revision=0,
        heads=sha256(HEADS).hexdigest(),
        blocks=sha256(BLOCKS).hexdigest(),
        heads_bytes=len(HEADS),
        blocks_bytes=len(BLOCKS),
        stream_origins="a" * 64,
    )


def bound_checkpoint(
    receipt: InventoryReceipt,
    scope: str = SCOPE,
) -> InventoryCheckpoint:
    return InventoryCheckpoint(
        format_version=5,
        origin=receipt.origin,
        generation=UUID(int=1),
        scope=scope,
        writer_id=UUID(int=2),
        heartbeat_id=UUID(int=3),
        cut=receipt.cut,
        last_full_cut=receipt.cut,
        size=receipt.size,
        layout_revision=receipt.layout_revision,
        heads=receipt.heads,
        blocks=receipt.blocks,
        stream_origins=receipt.stream_origins,
    )


def s3_body(content: bytes) -> AsyncMock:
    body = AsyncMock(spec=StreamingBody)
    body.read.side_effect = BytesIO(content).read

    return body


def s3_client(*bodies: AsyncMock) -> AsyncMock:
    client = AsyncMock(spec_set=S3Client)
    client.get_object.side_effect = [{"Body": body} for body in bodies]

    return client


def stalled_body() -> AsyncMock:
    async def stalled_read(amount: int) -> bytes:
        await asyncio.Event().wait()
        return b""

    body = s3_body(b"")
    body.read.side_effect = stalled_read

    return body


def inventory_reader(
    client: AsyncMock, *, checkpoint_limit: int = 1024
) -> InventoryReader:
    return InventoryReader(
        _settings=ArchiveSettings(
            checkpoint_bucket="guild-receipts",
            checkpoint_key="latest.json",
            max_checkpoint_bytes=checkpoint_limit,
            chunk_size=17,
        ),
        _storage=S3ObjectStorageAdapter(_client=client),
        _bucket="guild-inventory",
        _validator=InventoryCheckpointValidator(),
    )
