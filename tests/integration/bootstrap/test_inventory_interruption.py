from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
from unittest.mock import patch
from uuid import UUID

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.archive.inventory.exception import (
    InventoryDestinationExistsException,
)
from src.infra.adapters.archive.inventory.local.cleanup import InventoryCleanup
from src.infra.adapters.archive.inventory.receipt import decode_receipt, version_of
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.block_history import append, timestamp
from tests.factories.inventory_builder import inventory_builder, save_receipt
from tests.factories.inventory_limits.interruption import (
    InterruptionPoint,
    interrupt_build,
)


@pytest.mark.parametrize(
    ("point", "automatic"),
    [
        ("writing", False),
        ("writing", True),
        ("before_rename", False),
        ("after_rename", False),
        ("after_rename", True),
    ],
)
async def test_killed_builder_never_installs_a_partial_inventory(
    inventory_engine: AsyncEngine,
    config_path: Path,
    tmp_path: Path,
    point: InterruptionPoint,
    automatic: bool,
) -> None:
    config_path.write_text(config_path.read_text() + "\n[logging]\n[inventory]\n")
    engine = inventory_engine
    stream = UUID(int=1)
    sequences = (("history", "1"),)
    builder = inventory_builder(engine, InventorySettings())

    async with engine.begin() as connection:
        await append(connection, stream, 1, 31, sequences)

    initial = tmp_path / "initial"
    first = await builder.build(initial)
    previous = save_receipt(initial, first)
    committed = {
        file: file.read_bytes() for file in (previous.receipt_path, *initial.iterdir())
    }

    async with engine.begin() as connection:
        await append(connection, stream, 32, 35, sequences)

    earliest = await timestamp(engine)
    cut_arguments = [] if automatic else ["--cut", str(earliest)]
    cleanup = InventoryCleanup(_settings=InventorySettings(staging_retention_seconds=1))
    clock = "src.infra.adapters.archive.inventory.local.cleanup.time_ns"

    def check_active(pending: Path) -> None:
        with patch(clock, return_value=time_ns() + 10_000_000_000):
            entries = list(cleanup.scan(pending.parent.parent, apply=True))

        assert [entry.status for entry in entries] == ["active"]
        assert pending.parent.exists()

    with TemporaryDirectory(dir=tmp_path) as root:
        output = Path(root) / "next.json"
        destination = Path(root) / "next"
        staging = await interrupt_build(
            [
                "build",
                str(destination),
                *cut_arguments,
                "--previous",
                str(initial),
                str(previous.receipt_path),
            ],
            output,
            point=point,
            while_running=check_active,
        )

        after_rename = point == "after_rename"
        assert output.read_bytes() == b""
        assert staging.parent.parent == destination.parent
        assert staging.parent.name.startswith(".guild-inventory-")
        assert staging.parent.is_dir()
        assert staging.is_dir() != after_rename
        assert destination.is_dir() == after_rename
        assert all(path.read_bytes() == data for path, data in committed.items())

        with patch(clock, return_value=time_ns() + 10_000_000_000):
            (candidate,) = cleanup.scan(Path(root))

        assert candidate.status == "eligible"
        cut = candidate.cut
        assert cut is not None
        if automatic:
            assert cut >= earliest
        else:
            assert cut == earliest

        assert candidate.directory == staging.parent.name

        if after_rename:
            saved = decode_receipt((destination / "receipt.json").read_bytes())
            assert saved.cut == cut
            assert saved.compared_to == version_of(first)

            with pytest.raises(InventoryDestinationExistsException):
                await builder.build(destination, cut=cut, previous=previous)

        retry = Path(root) / "retry" if after_rename else destination
        result = await builder.build(retry, cut=cut, previous=previous)
        assert result.cut == cut
        assert result.compared_to == version_of(first)

        if point == "writing":
            assert (staging / "heads").stat().st_size > 0
            assert (staging / "blocks").stat().st_size == 0
            assert not (staging / "receipt.json").exists()
            assert (retry / "blocks").stat().st_size > 0
        else:
            interrupted = destination if after_rename else staging

            for part in ("heads", "blocks", "receipt.json"):
                assert (interrupted / part).read_bytes() == (retry / part).read_bytes()

        with patch(clock, return_value=time_ns() + 10_000_000_000):
            (removed,) = cleanup.scan(Path(root), apply=True)
            assert removed.status == "removed"
            assert not list(cleanup.scan(Path(root), apply=True))

        assert not staging.parent.exists()
        assert decode_receipt((destination / "receipt.json").read_bytes()) == result
        assert all(path.read_bytes() == data for path, data in committed.items())
