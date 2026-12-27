import asyncio
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pytest

from src.infra.adapters.archive.inventory.baseline import read_receipt
from src.infra.adapters.archive.inventory.exception import (
    InvalidInventoryCutException,
    InvalidInventoryReceiptException,
    InventoryComparisonException,
    InventoryOriginMismatchException,
)
from src.infra.adapters.archive.inventory.origin import InventoryOrigin
from src.infra.adapters.archive.inventory.receipt import version_of
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.inventory_builder import (
    ORIGIN,
    inventory_source,
    save_receipt,
    source_builder,
)


@pytest.mark.parametrize(
    "other",
    [replace(ORIGIN, cluster_id=UUID(int=8)), replace(ORIGIN, database_id=105)],
)
async def test_unrelated_source_is_rejected_before_opening_previous_files(
    tmp_path: Path,
    other: InventoryOrigin,
) -> None:
    source = inventory_source(empty_store=True)
    builder = source_builder(source, InventorySettings())
    directory = tmp_path / "first"
    first = await builder.build(directory)
    previous = save_receipt(directory, replace(first, origin=other))
    (directory / "heads").rename(directory / "unavailable")
    source.reset_mock()

    with pytest.raises(InventoryOriginMismatchException):
        await builder.build(tmp_path / "rejected", cut=first.cut, previous=previous)

    source.rows.assert_not_called()
    assert set(tmp_path.iterdir()) == {directory, previous.receipt_path}


async def test_origin_change_after_sealing_discards_the_attempt(tmp_path: Path) -> None:
    source = inventory_source()
    builder = source_builder(source, InventorySettings())
    directory = tmp_path / "first"
    first = await builder.build(directory)
    previous = save_receipt(directory, first)
    source.confirm.side_effect = InventoryOriginMismatchException()

    with pytest.raises(InventoryOriginMismatchException):
        await builder.build(tmp_path / "rejected", previous=previous)

    assert set(tmp_path.iterdir()) == {directory, previous.receipt_path}
    assert (
        directory / "receipt.json"
    ).read_bytes() == previous.receipt_path.read_bytes()


@pytest.mark.parametrize("downgrade", [False, True])
async def test_bound_receipt_cannot_switch_or_drop_the_previous_origin(
    tmp_path: Path,
    downgrade: bool,
) -> None:
    builder = source_builder(inventory_source(), InventorySettings())
    initial = tmp_path / "first"
    first = await builder.build(initial)
    current = replace(first, compared_to=version_of(first), cut=first.cut + 1)

    if downgrade:
        current = replace(current, format_version=1, origin=None)
    else:
        current = replace(current, origin=replace(ORIGIN, database_id=105))

    previous = save_receipt(initial, current)

    with pytest.raises(InvalidInventoryReceiptException):
        await read_receipt(previous.receipt_path, InventorySettings())


@pytest.mark.parametrize(
    ("cut", "size"),
    [("1798378576798123456.0000000000", 32), ("1798378576798123456.0000000001", 64)],
)
async def test_cut_cannot_regress_or_change_layout_in_place(
    tmp_path: Path,
    cut: str,
    size: int,
) -> None:
    initial = tmp_path / "initial"
    first = source_builder(inventory_source(), InventorySettings())
    previous = save_receipt(initial, await first.build(initial))

    source = inventory_source()
    builder = source_builder(source, InventorySettings(block_size=size))

    with pytest.raises(InvalidInventoryCutException):
        await builder.build(tmp_path / "rejected", cut=Decimal(cut), previous=previous)

    source.rows.assert_not_called()
    assert set(tmp_path.iterdir()) == {initial, previous.receipt_path}


async def test_same_cut_cannot_gain_new_owners(tmp_path: Path) -> None:
    initial = tmp_path / "initial"
    empty = source_builder(inventory_source(empty_store=True), InventorySettings())
    receipt = await empty.build(initial)
    previous = save_receipt(initial, receipt)
    builder = source_builder(inventory_source(), InventorySettings())

    with pytest.raises(InventoryComparisonException) as failure:
        await builder.build(tmp_path / "rejected", cut=receipt.cut, previous=previous)

    assert failure.value.part == "same cut"
    assert set(tmp_path.iterdir()) == {initial, previous.receipt_path}

    current = await builder.build(
        tmp_path / "later", cut=receipt.cut + 1, previous=previous
    )

    assert current.compared_to == version_of(receipt)
    assert current.heads_bytes > 0 and current.blocks_bytes > 0


async def test_new_empty_snapshot_still_checks_previous_heads(tmp_path: Path) -> None:
    initial = tmp_path / "initial"
    first = source_builder(inventory_source(), InventorySettings())
    receipt = await first.build(initial)
    previous = save_receipt(initial, receipt)
    empty = source_builder(inventory_source(empty_store=True), InventorySettings())

    with pytest.raises(InventoryComparisonException) as failure:
        await empty.build(tmp_path / "empty", cut=receipt.cut + 1, previous=previous)

    assert failure.value.part == "heads"
    assert set(tmp_path.iterdir()) == {initial, previous.receipt_path}


@pytest.mark.parametrize("damage", ["cut", "layout", "digest"])
async def test_inconsistent_comparison_in_saved_receipt(
    tmp_path: Path,
    damage: str,
) -> None:
    initial = tmp_path / "initial"
    builder = source_builder(inventory_source(), InventorySettings())
    current = await builder.build(initial)
    version = version_of(current)

    if damage == "cut":
        version = replace(version, cut=current.cut + 1)
    elif damage == "layout":
        version = replace(version, layout_revision=4)
    else:
        version = replace(version, heads="0" * 64)

    previous = save_receipt(initial, replace(current, compared_to=version))

    with pytest.raises(InvalidInventoryReceiptException):
        await read_receipt(previous.receipt_path, InventorySettings())


async def test_concurrent_builds_keep_independent_comparison_cursors(
    tmp_path: Path,
) -> None:
    initial = tmp_path / "initial"
    other = tmp_path / "other"
    small = source_builder(inventory_source(), InventorySettings(block_size=2))
    large = source_builder(inventory_source(), InventorySettings(block_size=3))

    first = await small.build(initial)
    second = await large.build(other)
    source = inventory_source()
    builder = source_builder(source, InventorySettings(block_size=3, buffer_bytes=11))

    left, right = await asyncio.gather(
        builder.build(
            tmp_path / "left", previous=save_receipt(initial, first), cut=first.cut + 1
        ),
        builder.build(
            tmp_path / "right", previous=save_receipt(other, second), cut=second.cut + 1
        ),
    )

    assert left.compared_to == version_of(first)
    assert right.compared_to == version_of(second)
    assert left.layout_revision == 2
    assert right.layout_revision == 1
    assert left.heads == right.heads == second.heads
    assert left.blocks == right.blocks == second.blocks
    assert source.rows.call_count == 8
