from collections.abc import AsyncIterator
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
from typing import BinaryIO

from src.infra.adapters.archive.exception import InventoryChecksumMismatchException
from src.infra.adapters.archive.inventory.codec import InventoryPart
from src.infra.adapters.archive.inventory.comparison import InventoryComparison
from src.infra.adapters.archive.inventory.exception import (
    InventoryBaselineReadException,
    InventoryLimitExceededException,
)
from src.infra.adapters.archive.inventory.files import file_operation
from src.infra.adapters.archive.inventory.origin import InventorySnapshot
from src.infra.adapters.archive.inventory.receipt import (
    InventoryBaseline,
    InventoryReceipt,
    InventoryVersion,
    decode_receipt,
    version_of,
)
from src.infra.adapters.archive.inventory.validator import InventoryReceiptValidator
from src.infra.adapters.archive.settings import InventorySettings


def _open_file(path: Path, part: str, stack: ExitStack) -> BinaryIO:
    try:
        if not path.is_file(follow_symlinks=False):
            raise InventoryBaselineReadException(part=part)

        return stack.enter_context(path.open("rb", buffering=0))

    except OSError as error:
        raise InventoryBaselineReadException(part=part) from error


async def _read(file: BinaryIO, size: int, part: str) -> bytes:
    try:
        return await file_operation(file.read, size)

    except OSError as error:
        raise InventoryBaselineReadException(part=part) from error


async def read_receipt(path: Path, settings: InventorySettings) -> InventoryReceipt:
    data = bytearray()

    with ExitStack() as stack:
        file = _open_file(path, "receipt", stack)
        remaining = settings.max_receipt_bytes

        while chunk := await _read(file, remaining + 1, "receipt"):
            if len(chunk) > remaining:
                raise InventoryLimitExceededException(part="receipt")

            data.extend(chunk)
            remaining -= len(chunk)

    receipt = decode_receipt(data)
    InventoryReceiptValidator.validate(receipt)

    return receipt


async def _previous_records(
    directory: Path,
    part: InventoryPart,
    receipt: InventoryReceipt,
    settings: InventorySettings,
    stack: ExitStack,
) -> AsyncIterator[bytes]:
    remaining = receipt.heads_bytes if part == "heads" else receipt.blocks_bytes
    expected = receipt.heads if part == "heads" else receipt.blocks

    if remaining > settings.max_file_bytes:
        raise InventoryLimitExceededException(part=part)

    file = _open_file(directory / part, part, stack)
    checksum = sha256()
    pending = bytearray()

    while chunk := await _read(file, min(settings.buffer_bytes, remaining + 1), part):
        if len(chunk) > remaining:
            raise InventoryChecksumMismatchException(part=part)

        checksum.update(chunk)
        remaining -= len(chunk)
        offset = 0

        while offset < len(chunk):
            end = chunk.find(b"\n", offset)
            stop = len(chunk) if end < 0 else end + 1

            if len(pending) + stop - offset > settings.max_page_bytes:
                raise InventoryLimitExceededException(part=part)

            pending.extend(chunk[offset:stop])
            offset = stop

            if end >= 0:
                yield bytes(pending)
                pending.clear()

    if pending or remaining or checksum.hexdigest() != expected:
        raise InventoryChecksumMismatchException(part=part)


async def open_baseline(
    baseline: InventoryBaseline,
    snapshot: InventorySnapshot,
    settings: InventorySettings,
    stack: ExitStack,
) -> tuple[InventoryVersion, InventoryComparison]:
    receipt = await read_receipt(baseline.receipt_path, settings)
    InventoryReceiptValidator.validate_baseline(receipt, snapshot, settings.block_size)

    directory = baseline.directory

    comparison = InventoryComparison(
        heads=_previous_records(directory, "heads", receipt, settings, stack),
        blocks=_previous_records(directory, "blocks", receipt, settings, stack),
        size=receipt.size,
    )

    return version_of(receipt), comparison
