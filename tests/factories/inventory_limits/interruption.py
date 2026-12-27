import asyncio
import multiprocessing
import signal
from collections.abc import Callable
from contextlib import redirect_stdout
from multiprocessing.connection import Connection
from pathlib import Path
from typing import Literal, Never
from unittest.mock import patch

from src.bootstrap.archive import main
from src.infra.adapters.archive.inventory.files import InventoryFile

type InterruptionPoint = Literal["writing", "before_rename", "after_rename"]


def _build(
    channel: Connection,
    arguments: list[str],
    output: Path,
    point: InterruptionPoint,
) -> None:
    rename = Path.rename
    write = InventoryFile._write
    destination = Path(arguments[1])

    def pause(staging: Path) -> Never:
        channel.send(staging)
        channel.recv()

        raise AssertionError("Unexpected resume of interrupted inventory build")

    async def write_first_chunk(file: InventoryFile, data: bytes) -> None:
        await write(file, data)
        (staging,) = destination.parent.glob(".guild-inventory-*/pending")
        pause(staging)

    def publish(staging: Path, target: Path) -> Path:
        if target != destination:
            return rename(staging, target)

        if point == "after_rename":
            rename(staging, target)

        pause(staging)

    boundary = (
        patch.object(InventoryFile, "_write", write_first_chunk)
        if point == "writing"
        else patch.object(Path, "rename", publish)
    )

    with (
        channel,
        output.open("x", buffering=1) as receipt,
        redirect_stdout(receipt),
        boundary,
    ):
        main(arguments)


async def interrupt_build(
    arguments: list[str],
    output: Path,
    *,
    point: InterruptionPoint,
    while_running: Callable[[Path], None] | None = None,
) -> Path:
    context = multiprocessing.get_context("spawn")
    reader, writer = context.Pipe()
    child = context.Process(
        target=_build,
        args=(writer, arguments, output, point),
    )
    child.start()
    writer.close()

    try:
        assert await asyncio.to_thread(reader.poll, 20)
        staging = reader.recv()
        assert isinstance(staging, Path)
        assert child.is_alive()

        if while_running is not None:
            while_running(staging)
            assert child.is_alive()

        child.kill()
        await asyncio.to_thread(child.join, 10)
        assert child.exitcode == -signal.SIGKILL

        return staging
    finally:
        reader.close()

        if child.is_alive():
            child.kill()
            child.join()

        child.close()
