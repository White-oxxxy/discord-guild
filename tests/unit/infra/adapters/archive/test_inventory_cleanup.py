import os
from contextlib import ExitStack
from pathlib import Path
from time import time_ns
from unittest.mock import patch

import pytest
from msgspec import json

from src.infra.adapters.archive.inventory.local.cleanup import (
    InventoryCleanup,
    InventoryCleanupEntry,
)
from src.infra.adapters.archive.inventory.local.inspection import (
    InventoryCandidate,
    inspect_staging,
)
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.inventory_builder import inventory_source, source_builder
from tests.factories.inventory_limits.staging import STAGING_CUT, abandoned_inventory

CLOCK = "src.infra.adapters.archive.inventory.local.cleanup.time_ns"
DAY = 86_400_000_000_000


def expired_scan(parent: Path) -> InventoryCleanupEntry:
    cleanup = InventoryCleanup(_settings=InventorySettings())

    with patch(CLOCK, return_value=time_ns() + 2 * DAY):
        (entry,) = cleanup.scan(parent, apply=True)

    return entry


def test_cleanup_counts_age_from_the_latest_change_and_requires_apply(
    tmp_path: Path,
) -> None:
    root = abandoned_inventory(tmp_path)
    last_write = time_ns() + DAY
    os.utime(root / "pending" / "blocks", ns=(last_write, last_write))
    cleanup = InventoryCleanup(_settings=InventorySettings())

    with patch(CLOCK, return_value=last_write + DAY - 1):
        (recent,) = cleanup.scan(tmp_path, apply=True)
        assert recent.status == "recent"

    with patch(CLOCK, return_value=last_write + DAY):
        (report,) = cleanup.scan(tmp_path)
        assert report.status == "eligible"
        assert report.directory == root.name
        assert report.cut == STAGING_CUT
        assert (root / "pending" / "heads").read_bytes() == b"partial"

        (removed,) = cleanup.scan(tmp_path, apply=True)
        assert removed.status == "removed"
        assert not root.exists()
        assert not list(cleanup.scan(tmp_path, apply=True))


async def test_cleanup_never_removes_completed_or_unmarked_directories(
    tmp_path: Path,
) -> None:
    target = tmp_path / ".guild-inventory-completed"
    await source_builder(inventory_source(), InventorySettings()).build(target)
    before = {path: path.read_bytes() for path in target.iterdir()}

    legacy = tmp_path / ".guild-inventory-legacy" / "pending"
    legacy.mkdir(parents=True, mode=0o700)
    (legacy / "heads").write_bytes(b"old format")

    other = tmp_path / "other"
    other.mkdir()
    nested = abandoned_inventory(other)
    (tmp_path / ".guild-inventory-alias").symlink_to(nested, target_is_directory=True)

    cleanup = InventoryCleanup(_settings=InventorySettings())
    with patch(CLOCK, return_value=time_ns() + 2 * DAY):
        entries = list(cleanup.scan(tmp_path, apply=True))

    assert [entry.status for entry in entries] == ["skipped"] * 3
    assert nested.is_dir()
    assert (legacy / "heads").read_bytes() == b"old format"
    assert {path: path.read_bytes() for path in target.iterdir()} == before


@pytest.mark.parametrize(
    "content",
    [b"", b"{}", b"invalid", b" " * 2048, b'{"cut":"1","cut":"2"}'],
)
def test_unrecognized_marker_preserves_files(tmp_path: Path, content: bytes) -> None:
    root = abandoned_inventory(tmp_path)
    (root / "attempt.json").write_bytes(content)

    assert expired_scan(tmp_path).status == "skipped"
    assert (root / "pending" / "heads").read_bytes() == b"partial"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("format", "guild-inventory-v2"),
        ("directory", ".guild-inventory-other"),
        ("inode", 0),
        ("pending_inode", 0),
        ("cut", "-1"),
        ("unexpected", True),
    ],
)
def test_mismatched_marker_is_not_a_cleanup_permit(
    tmp_path: Path,
    field: str,
    value: str | int | bool,
) -> None:
    root = abandoned_inventory(tmp_path)
    marker = root / "attempt.json"
    data = json.decode(marker.read_bytes())
    data[field] = value
    marker.write_bytes(json.encode(data))

    assert expired_scan(tmp_path).status == "skipped"
    assert marker.exists()


@pytest.mark.parametrize("part", ["attempt.json", "pending/heads", "pending/blocks"])
@pytest.mark.parametrize("hardlink", [False, True])
def test_links_are_neither_followed_nor_deleted(
    tmp_path: Path,
    part: str,
    hardlink: bool,
) -> None:
    root = abandoned_inventory(tmp_path)
    linked = root / part
    other = linked.rename(tmp_path / "protected")
    original = other.read_bytes()

    if hardlink:
        linked.hardlink_to(other)
    else:
        linked.symlink_to(other)

    assert expired_scan(tmp_path).status == "skipped"
    assert linked.exists()
    assert other.read_bytes() == original


@pytest.mark.parametrize("part", ["extra", "pending/extra", "pending/receipt.json"])
def test_unexpected_files_and_subdirectories_protect_the_whole_build(
    tmp_path: Path,
    part: str,
) -> None:
    root = abandoned_inventory(tmp_path)
    extra = root / part
    if part == "pending/receipt.json":
        extra.mkdir()
    else:
        extra.write_bytes(b"unexpected")

    assert expired_scan(tmp_path).status == "skipped"
    assert (root / "pending" / "heads").exists()
    assert extra.exists()


def test_replaced_pending_directory_is_preserved(tmp_path: Path) -> None:
    root = abandoned_inventory(tmp_path)
    pending = root / "pending"
    pending.rename(tmp_path / "original")
    pending.mkdir(mode=0o700)
    (pending / "blocks").write_bytes(b"another build")

    assert expired_scan(tmp_path).status == "skipped"
    assert (pending / "blocks").read_bytes() == b"another build"


def test_another_cleaner_cannot_claim_the_same_directory(tmp_path: Path) -> None:
    root = abandoned_inventory(tmp_path)

    def competing_scan(
        fd: int, name: str, stack: ExitStack
    ) -> InventoryCandidate | None:
        assert expired_scan(tmp_path).status == "active"
        return inspect_staging(fd, name, stack)

    with patch(
        "src.infra.adapters.archive.inventory.local.cleanup.inspect_staging",
        side_effect=competing_scan,
    ):
        assert expired_scan(tmp_path).status == "removed"

    assert not root.exists()


def test_changed_file_is_left_alone_after_checking_the_marker(tmp_path: Path) -> None:
    root = abandoned_inventory(tmp_path)
    changed = root / "pending" / "blocks"

    def change_file(fd: int, name: str, stack: ExitStack) -> InventoryCandidate | None:
        candidate = inspect_staging(fd, name, stack)
        changed.write_bytes(b"new")

        return candidate

    with patch(
        "src.infra.adapters.archive.inventory.local.cleanup.inspect_staging",
        side_effect=change_file,
    ):
        assert expired_scan(tmp_path).status == "skipped"

    assert changed.read_bytes() == b"new"
    assert (root / "pending" / "heads").read_bytes() == b"partial"
