import asyncio
import os
from collections.abc import Callable
from decimal import Decimal
from errno import EDQUOT, EIO, ENOSPC
from io import BytesIO
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from src.infra.adapters.archive.inventory.exception import (
    InvalidInventoryCutException,
    InventoryBuildTimeoutException,
    InventoryDestinationExistsException,
    InventoryDiskFullException,
    InventoryFileException,
    InventoryLimitExceededException,
    InventoryPublicationUnconfirmedException,
)
from src.infra.adapters.archive.inventory.files import InventoryFile
from src.infra.adapters.archive.inventory.receipt import decode_receipt
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.inventory_builder import (
    inventory_snapshot,
    inventory_source,
    save_receipt,
    source_builder,
)


async def test_exact_cut_is_shared_by_all_four_tables(tmp_path: Path) -> None:
    source = inventory_source()
    inventory = source_builder(source, InventorySettings())
    cut = Decimal("1798378576798123456.0000000007")

    explicit = await inventory.build(tmp_path / "explicit", cut=cut)
    assert explicit.cut == cut
    source.snapshot.assert_awaited_once_with(cut)
    source.confirm.assert_awaited_once_with(inventory_snapshot(cut))
    assert [call.args[1] for call in source.rows.call_args_list] == [
        inventory_snapshot(cut)
    ] * 4

    source.reset_mock()
    automatic = await inventory.build(tmp_path / "automatic")
    source.snapshot.assert_awaited_once_with(None)
    source.confirm.assert_awaited_once_with(inventory_snapshot())
    assert automatic.cut == inventory_snapshot().cut
    assert [call.args[1] for call in source.rows.call_args_list] == [
        inventory_snapshot()
    ] * 4


@pytest.mark.parametrize(
    "cut",
    ["0", "-1", "NaN", "Infinity", "1.00000000001", "9223372036854775808"],
)
async def test_invalid_cut_never_reaches_source(tmp_path: Path, cut: str) -> None:
    source = inventory_source()
    inventory = source_builder(source, InventorySettings())

    with pytest.raises(InvalidInventoryCutException):
        await inventory.build(tmp_path / "invalid", cut=Decimal(cut))

    assert not list(tmp_path.iterdir())
    source.snapshot.assert_not_awaited()
    source.rows.assert_not_called()


async def test_existing_destination_is_untouched(tmp_path: Path) -> None:
    source = inventory_source()
    destination = tmp_path / "previous"
    destination.mkdir()
    (destination / "heads").write_bytes(b"existing")

    with pytest.raises(InventoryDestinationExistsException):
        await source_builder(source, InventorySettings()).build(destination)

    assert (destination / "heads").read_bytes() == b"existing"
    source.snapshot.assert_not_awaited()
    assert set(tmp_path.iterdir()) == {destination}


async def test_concurrent_export_does_not_replace_the_winner(tmp_path: Path) -> None:
    destination = tmp_path / "inventory"
    original = InventoryFile._write

    async def competing_build(file: InventoryFile, data: bytes) -> None:
        await original(file, data)
        if not destination.exists():
            destination.mkdir()
            (destination / "blocks").write_bytes(b"winner")

    with (
        patch.object(InventoryFile, "_write", competing_build),
        pytest.raises(InventoryDestinationExistsException),
    ):
        await source_builder(inventory_source(), InventorySettings()).build(destination)

    assert list(destination.iterdir()) == [destination / "blocks"]
    assert (destination / "blocks").read_bytes() == b"winner"
    assert set(tmp_path.iterdir()) == {destination}


async def test_failed_write_discards_staging_directory(tmp_path: Path) -> None:
    with (
        patch.object(InventoryFile, "_write", side_effect=OSError("disk full")),
        pytest.raises(InventoryFileException) as failure,
    ):
        await source_builder(inventory_source(), InventorySettings()).build(
            tmp_path / "failed"
        )

    assert isinstance(failure.value.__cause__, OSError)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("stage", ["open", "write", "rename"])
@pytest.mark.parametrize("code", [ENOSPC, EDQUOT])
async def test_space_error_never_publishes_inventory(
    tmp_path: Path,
    stage: str,
    code: int,
) -> None:
    directory = tmp_path / "initial"
    builder = source_builder(inventory_source(), InventorySettings())
    receipt = await builder.build(directory)
    previous = save_receipt(directory, receipt)
    target = tmp_path / "next"
    fault = OSError(code, "Out of storage", "private-path")
    failures = {
        "open": patch(
            "src.infra.adapters.archive.inventory.local.staging.TemporaryDirectory",
            side_effect=fault,
        ),
        "write": patch.object(InventoryFile, "_write", side_effect=fault),
        "rename": patch.object(Path, "rename", side_effect=fault),
    }

    with failures[stage], pytest.raises(InventoryDiskFullException) as failure:
        await builder.build(target, previous=previous)

    assert failure.value.__cause__ is fault
    assert "private-path" not in str(failure.value)
    assert set(tmp_path.iterdir()) == {directory, previous.receipt_path}

    retry = await builder.build(target, previous=previous)
    assert retry.heads == receipt.heads
    assert retry.blocks == receipt.blocks


async def test_cancelled_write_finishes_before_staging_is_removed(
    tmp_path: Path,
) -> None:
    target = tmp_path / "cancelled"
    started = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    original = asyncio.to_thread

    async def pending[T, R](write: Callable[[T], R], data: T) -> R:
        if not isinstance(data, bytes):
            return await original(write, data)

        started.set()
        await release.wait()
        size = write(data)
        finished.set()

        return size

    inventory = source_builder(inventory_source(), InventorySettings(buffer_bytes=1))

    with patch("asyncio.to_thread", pending):
        task = asyncio.create_task(inventory.build(target))
        await asyncio.wait_for(started.wait(), timeout=1)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        assert not target.exists()
        release.set()

        with pytest.raises(asyncio.CancelledError):
            await task

    assert finished.is_set()
    assert not list(tmp_path.iterdir())


async def test_timeout_removes_unfinished_files(tmp_path: Path) -> None:
    source = inventory_source()
    inventory = source_builder(source, InventorySettings())

    with (
        patch("asyncio.timeout", return_value=asyncio.timeout(0)) as budget,
        pytest.raises(InventoryBuildTimeoutException),
    ):
        await inventory.build(tmp_path / "aborted")

    budget.assert_called_once_with(300)
    assert not list(tmp_path.iterdir())


async def test_file_limit_stops_build_before_publication(tmp_path: Path) -> None:
    inventory = source_builder(
        inventory_source(),
        InventorySettings(buffer_bytes=1, max_file_bytes=200),
    )

    with pytest.raises(InventoryLimitExceededException) as failure:
        await inventory.build(tmp_path / "too-big")

    assert failure.value.part == "heads"
    assert not list(tmp_path.iterdir())


async def test_buffer_flush_and_exact_file_limit() -> None:
    output = BytesIO()
    settings = InventorySettings(buffer_bytes=5, max_file_bytes=8)
    file = InventoryFile(output, "blocks", settings)

    await file.append(b"123")
    assert output.getvalue() == b""

    await file.append(b"4567")
    assert output.getvalue() == b"123"

    await file.append(b"8")
    await file.flush()
    assert output.getvalue() == b"12345678"

    with pytest.raises(InventoryLimitExceededException):
        await file.append(b"9")

    assert file.size_bytes == 8


async def test_short_write_is_an_error() -> None:
    output = MagicMock(spec=BytesIO)
    output.write.return_value = 1
    file = InventoryFile(output, "heads", InventorySettings(buffer_bytes=1))

    with pytest.raises(InventoryFileException):
        await file.append(b"partial")


async def test_local_receipt_must_fit_the_read_limit_including_newline(
    tmp_path: Path,
) -> None:
    first = tmp_path / "initial"
    source = inventory_source()
    initial = await source_builder(source, InventorySettings()).build(first)
    content = (first / "receipt.json").read_bytes()

    assert content.endswith(b"\n")
    assert decode_receipt(content) == initial

    exact = InventorySettings(max_receipt_bytes=len(content))
    await source_builder(source, exact).build(tmp_path / "exact")
    assert (tmp_path / "exact" / "receipt.json").read_bytes() == content

    limited = InventorySettings(max_receipt_bytes=len(content) - 1)
    with pytest.raises(InventoryLimitExceededException) as failure:
        await source_builder(source, limited).build(tmp_path / "small")

    assert failure.value.part == "receipt"
    assert set(tmp_path.iterdir()) == {first, tmp_path / "exact"}


@pytest.mark.parametrize("part", ["heads", "blocks", "receipt.json", "pending"])
async def test_failed_sync_prevents_publishing_any_files(
    tmp_path: Path,
    part: str,
) -> None:
    builder = source_builder(inventory_source(), InventorySettings())
    fsync = os.fsync

    def reject_part(descriptor: int) -> None:
        (pending,) = tmp_path.glob(".guild-inventory-*/pending")
        target = pending if part == "pending" else pending / part

        if target.exists() and os.path.samestat(target.stat(), os.fstat(descriptor)):
            raise OSError(EIO, "private-path")

        fsync(descriptor)

    with (
        patch("os.fsync", reject_part),
        pytest.raises(InventoryFileException) as failure,
    ):
        await builder.build(tmp_path / "output")

    assert isinstance(failure.value.__cause__, OSError)
    assert failure.value.__cause__.errno == EIO
    assert not list(tmp_path.iterdir())


async def test_failed_parent_sync_leaves_complete_files_with_uncertain_durability(
    tmp_path: Path,
) -> None:
    builder = source_builder(inventory_source(), InventorySettings())
    target = tmp_path / "unconfirmed"
    fsync = os.fsync

    def fail_after_rename(descriptor: int) -> None:
        if target.exists() and os.path.samestat(tmp_path.stat(), os.fstat(descriptor)):
            raise OSError(EIO, "private-path")

        fsync(descriptor)

    with (
        patch("os.fsync", fail_after_rename),
        pytest.raises(InventoryPublicationUnconfirmedException),
    ):
        await builder.build(target)

    assert set(tmp_path.iterdir()) == {target}
    saved = decode_receipt((target / "receipt.json").read_bytes())

    with pytest.raises(InventoryDestinationExistsException):
        await builder.build(target)

    retry = tmp_path / "retry"
    assert await builder.build(retry, cut=saved.cut) == saved

    for part in ("heads", "blocks", "receipt.json"):
        assert (target / part).read_bytes() == (retry / part).read_bytes()
