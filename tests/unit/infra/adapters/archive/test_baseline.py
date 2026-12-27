import asyncio
import json
from collections.abc import Callable
from hashlib import sha256
from pathlib import Path
from typing import BinaryIO
from unittest.mock import patch

import pytest

from src.infra.adapters.archive.exception import InventoryChecksumMismatchException
from src.infra.adapters.archive.inventory.baseline import read_receipt
from src.infra.adapters.archive.inventory.exception import (
    InvalidInventoryReceiptException,
    InventoryBaselineReadException,
    InventoryComparisonException,
    InventoryLimitExceededException,
)
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.inventory_builder import (
    inventory_source,
    save_receipt,
    source_builder,
)


@pytest.mark.parametrize(
    "change",
    [
        {"cut": "NaN"},
        {"cut": "12.12345678901"},
        {"size": True},
        {"size": 0},
        {"size": 64, "layout_revision": 0},
        {"layout_revision": -1},
        {"heads": "0" * 63},
        {"blocks": "G" * 64},
        {"stream_origins": "not-a-digest"},
        {"stream_origins": None},
        {"format_version": True},
        {"format_version": 1},
        {"format_version": 3},
        {"origin": None},
        {"origin": {}},
        {"origin": {"cluster_id": "not-a-uuid", "database_id": 104}},
        {"origin": {"cluster_id": "0" * 32, "database_id": 104}},
        {"origin": {"cluster_id": "7" * 32, "database_id": 0}},
        {"origin": {"cluster_id": "7" * 32, "database_id": 2**32}},
        {"origin": {"cluster_id": "7" * 32, "database_id": False}},
        {"heads_bytes": -1},
        {"blocks_bytes": False},
    ],
)
async def test_invalid_receipt_stops_before_scanning(
    tmp_path: Path,
    change: dict[str, object],
) -> None:
    source = inventory_source()
    builder = source_builder(source, InventorySettings())
    initial = tmp_path / "initial"
    receipt = await builder.build(initial)
    previous = save_receipt(initial, receipt)
    values = json.loads(previous.receipt_path.read_bytes())
    previous.receipt_path.write_text(json.dumps(values | change))
    source.rows.reset_mock()

    with pytest.raises(InvalidInventoryReceiptException):
        await builder.build(tmp_path / "rejected", cut=receipt.cut, previous=previous)

    source.rows.assert_not_called()
    assert set(tmp_path.iterdir()) == {initial, previous.receipt_path}


@pytest.mark.parametrize(
    "document",
    [b"\xff", b"[]", b"{}", b"[" * 1500],
)
async def test_receipt_is_a_single_unambiguous_json_document(
    tmp_path: Path,
    document: bytes,
) -> None:
    path = tmp_path / "receipt.json"
    path.write_bytes(document)

    with pytest.raises(InvalidInventoryReceiptException):
        await read_receipt(path, InventorySettings())


async def test_duplicate_cut_in_an_otherwise_valid_receipt(tmp_path: Path) -> None:
    initial = tmp_path / "initial"
    builder = source_builder(inventory_source(), InventorySettings())
    receipt = await builder.build(initial)
    path = save_receipt(initial, receipt).receipt_path
    data = path.read_bytes()
    path.write_bytes(b'{"cut":"1",' + data[1:])

    with pytest.raises(InvalidInventoryReceiptException):
        await read_receipt(path, InventorySettings())


@pytest.mark.parametrize("part", ["receipt", "heads", "blocks"])
async def test_missing_baseline_never_falls_back_to_first_build(
    tmp_path: Path,
    part: str,
) -> None:
    builder = source_builder(inventory_source(), InventorySettings())
    initial = tmp_path / "initial"
    previous = save_receipt(initial, await builder.build(initial))
    path = previous.receipt_path if part == "receipt" else initial / part
    path.rename(path.with_suffix(".missing"))
    before = set(tmp_path.iterdir())

    with pytest.raises(InventoryBaselineReadException) as failure:
        await builder.build(tmp_path / "rejected", previous=previous)

    assert failure.value.part == part
    assert set(tmp_path.iterdir()) == before


@pytest.mark.parametrize("part", ["heads", "blocks"])
@pytest.mark.parametrize("change", ["checksum", "shorter", "longer"])
async def test_baseline_files_must_match_size_and_digest(
    tmp_path: Path,
    part: str,
    change: str,
) -> None:
    builder = source_builder(inventory_source(), InventorySettings(buffer_bytes=17))
    initial = tmp_path / "initial"
    previous = save_receipt(initial, await builder.build(initial))
    values = json.loads(previous.receipt_path.read_bytes())

    if change == "checksum":
        values[part] = "0" * 64
    else:
        values[f"{part}_bytes"] += 1 if change == "longer" else -1

    previous.receipt_path.write_text(json.dumps(values))

    with pytest.raises(InventoryChecksumMismatchException) as failure:
        await builder.build(tmp_path / "rejected", previous=previous)

    assert failure.value.part == part
    assert set(tmp_path.iterdir()) == {initial, previous.receipt_path}


@pytest.mark.parametrize(
    ("part", "damage"),
    [
        ("heads", "duplicate"),
        ("heads", "bad-json"),
        ("heads", "noncanonical"),
        ("blocks", "duplicate"),
        ("blocks", "missing"),
        ("blocks", "position"),
    ],
)
async def test_consistent_hashes_do_not_make_invalid_records_valid(
    tmp_path: Path,
    part: str,
    damage: str,
) -> None:
    builder = source_builder(inventory_source(), InventorySettings())
    initial = tmp_path / "initial"
    previous = save_receipt(initial, await builder.build(initial))
    path = initial / part
    data = path.read_bytes()
    lines = data.splitlines(keepends=True)

    match damage:
        case "duplicate":
            data += lines[-1]
        case "bad-json":
            data = b"invalid\n"
        case "noncanonical":
            data = b" " + data
        case "missing":
            data = b"".join(lines[:-1])
        case "position":
            data = data.replace(b"],1,", b"],2,", 1)

    path.write_bytes(data)
    values = json.loads(previous.receipt_path.read_bytes())
    values[part] = sha256(data).hexdigest()
    values[f"{part}_bytes"] = len(data)
    previous.receipt_path.write_text(json.dumps(values))

    with pytest.raises(InventoryComparisonException) as failure:
        await builder.build(tmp_path / "rejected", previous=previous)

    assert failure.value.part == part
    assert set(tmp_path.iterdir()) == {initial, previous.receipt_path}


@pytest.mark.parametrize("part", ["receipt", "heads", "record"])
async def test_baseline_limits(tmp_path: Path, part: str) -> None:
    initial = tmp_path / "initial"
    source = inventory_source()
    builder = source_builder(source, InventorySettings())
    previous = save_receipt(initial, await builder.build(initial))

    if part == "receipt":
        settings = InventorySettings(max_receipt_bytes=10)
    elif part == "heads":
        settings = InventorySettings(max_file_bytes=128)
    else:
        settings = InventorySettings(max_page_bytes=120, buffer_bytes=23)

    current = source_builder(source, settings)
    with pytest.raises(InventoryLimitExceededException) as failure:
        await current.build(tmp_path / "rejected", previous=previous)

    assert failure.value.part == ("heads" if part == "record" else part)
    assert set(tmp_path.iterdir()) == {initial, previous.receipt_path}


async def test_cancelled_read_finishes_before_closing_files(tmp_path: Path) -> None:
    builder = source_builder(inventory_source(), InventorySettings())
    initial = tmp_path / "initial"
    previous = save_receipt(initial, await builder.build(initial))
    entered = asyncio.Event()
    release = asyncio.Event()
    opened: list[BinaryIO] = []
    thread = asyncio.to_thread

    async def pause[T, R](operation: Callable[[T], R], value: T) -> R:
        file: BinaryIO = getattr(operation, "__self__")

        if operation.__name__ == "read" and file.name == str(initial / "blocks"):
            opened.append(file)
            entered.set()
            await release.wait()

        return await thread(operation, value)

    with patch("asyncio.to_thread", pause):
        pending = asyncio.create_task(
            builder.build(tmp_path / "cancelled", previous=previous)
        )
        await asyncio.wait_for(entered.wait(), timeout=2)

        pending.cancel()
        await asyncio.sleep(0)
        assert not pending.done()
        assert not opened[0].closed
        release.set()

        with pytest.raises(asyncio.CancelledError):
            await pending

    assert opened[0].closed
    assert set(tmp_path.iterdir()) == {initial, previous.receipt_path}


async def test_failed_read_midway_releases_previous_files(tmp_path: Path) -> None:
    initial = tmp_path / "initial"
    builder = source_builder(inventory_source(), InventorySettings(buffer_bytes=24))
    previous = save_receipt(initial, await builder.build(initial))
    opened: list[BinaryIO] = []

    async def read(operation: Callable[[int], bytes], size: int) -> bytes:
        file: BinaryIO = getattr(operation, "__self__")

        if file.name == str(initial / "heads"):
            if file.tell():
                raise OSError("read interrupted")

            opened.append(file)

        return operation(size)

    with (
        patch("src.infra.adapters.archive.inventory.baseline.file_operation", read),
        pytest.raises(InventoryBaselineReadException) as failure,
    ):
        await builder.build(tmp_path / "rejected", previous=previous)

    assert failure.value.part == "heads"
    assert isinstance(failure.value.__cause__, OSError)
    assert opened[0].closed
    assert set(tmp_path.iterdir()) == {initial, previous.receipt_path}
