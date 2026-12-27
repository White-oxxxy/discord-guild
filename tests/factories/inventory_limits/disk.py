import asyncio
import json
from collections.abc import Iterator
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from errno import ENOSPC
from io import StringIO, TextIOWrapper
from pathlib import Path
from shutil import disk_usage
from tempfile import TemporaryDirectory, TemporaryFile
from unittest.mock import patch

from src.bootstrap.archive import main
from src.infra.adapters.archive.inventory.exception import InventoryDiskFullException
from src.infra.adapters.archive.inventory.receipt import decode_receipt, version_of
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.inventory_builder import (
    inventory_source,
    save_receipt,
    source_builder,
)

LIMIT = 128 * 1024


@contextmanager
def restrict_space(directory: Path, available: int) -> Iterator[None]:
    before = disk_usage(directory)
    assert before.total == LIMIT
    assert before.free > available

    with TemporaryFile(dir=directory) as reserve:
        reserve.write(bytes(min(LIMIT, before.free - available)))
        reserve.flush()
        assert disk_usage(directory).free == available
        yield


async def run(directory: Path, available: int) -> None:
    builder = source_builder(inventory_source(), InventorySettings())
    initial = directory / "initial"
    receipt = await builder.build(initial)
    previous = save_receipt(initial, receipt)
    target = directory / "next"

    with restrict_space(directory, available):
        try:
            await builder.build(target, cut=receipt.cut, previous=previous)

        except InventoryDiskFullException as error:
            cause = error.__cause__
            assert isinstance(cause, OSError)
            assert cause.errno == ENOSPC

        else:
            raise AssertionError("Expected the temporary disk to fill up")

        assert set(directory.iterdir()) == {initial, previous.receipt_path}
        assert disk_usage(directory).free == available

    result = await builder.build(target, cut=receipt.cut, previous=previous)
    assert version_of(result) == version_of(receipt) == result.compared_to

    print(json.dumps({"available": available, "errno": ENOSPC}))


def fail_receipt(directory: Path) -> None:
    builder = source_builder(inventory_source(), InventorySettings())
    initial = directory / "initial"
    receipt = asyncio.run(builder.build(initial))
    previous = save_receipt(initial, receipt)
    target = directory / "next"
    output = Path("/output/next.json")
    arguments = [
        "--cut",
        str(receipt.cut),
        "--previous",
        str(initial),
        str(previous.receipt_path),
    ]

    with patch("src.bootstrap.archive.build_inventory", builder.build):
        with (
            restrict_space(output.parent, 0),
            output.open("xb", buffering=0) as raw,
            TextIOWrapper(raw, encoding="utf-8", write_through=True) as sink,
            redirect_stdout(sink),
            redirect_stderr(StringIO()) as errors,
        ):
            status = main(["build", str(target), *arguments])
            assert disk_usage(output.parent).free == 0

        assert status == 1
        assert (
            errors.getvalue()
            == "Inventory files created. Cannot write receipt to stdout\n"
        )
        assert output.read_bytes() == b""
        local = (target / "receipt.json").read_bytes()
        assert decode_receipt(local).compared_to == version_of(receipt)

        retry = directory / "retry"
        restored = directory / "retry.json"
        with restored.open("x", encoding="utf-8") as file, redirect_stdout(file):
            code = main(["build", str(retry), *arguments])

    assert code == 0
    assert restored.read_bytes() == local
    result = decode_receipt(local)
    assert version_of(result) == version_of(receipt) == result.compared_to

    for part in ("heads", "blocks", "receipt.json"):
        assert (target / part).read_bytes() == (retry / part).read_bytes()

    print(json.dumps({"stdout_available": 0, "exit_code": status}))


if __name__ == "__main__":
    for space in (0, 4096, 8192, 12288):
        with TemporaryDirectory(dir="/scratch") as root:
            asyncio.run(run(Path(root), space))

    with TemporaryDirectory(dir="/scratch") as root:
        fail_receipt(Path(root))
