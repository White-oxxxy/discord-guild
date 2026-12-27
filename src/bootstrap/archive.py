import asyncio
import os
import re
import sys
from argparse import ArgumentParser
from collections import Counter
from collections.abc import Sequence
from contextlib import closing, suppress
from decimal import Decimal
from pathlib import Path
from typing import TextIO

from msgspec import json

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.archive.exception import ArchiveException
from src.infra.adapters.archive.inventory.builder import InventoryBuilder
from src.infra.adapters.archive.inventory.exception import InvalidInventoryCutException
from src.infra.adapters.archive.inventory.local.cleanup import InventoryCleanup
from src.infra.adapters.archive.inventory.reader import InventoryReader, InventoryReport
from src.infra.adapters.archive.inventory.receipt import (
    InventoryBaseline,
    InventoryReceipt,
)
from src.infra.adapters.log.exception import LoggingConfigurationException
from src.infra.adapters.s3.exception import S3Exception
from src.infra.exception import ConfigError


async def inspect_inventory() -> InventoryReport:
    async with create_container(process="archive") as app, app() as request:
        reader = await request.get(InventoryReader)

        return await reader.inspect()


async def build_inventory(
    destination: Path,
    *,
    cut: Decimal | None = None,
    previous: InventoryBaseline | None = None,
) -> InventoryReceipt:
    async with create_container(process="archive_build") as app, app() as request:
        builder = await request.get(InventoryBuilder)

        return await builder.build(destination, cut=cut, previous=previous)


def _cut(value: str) -> Decimal:
    if not re.fullmatch(r"[0-9]{1,19}(?:\.[0-9]{1,10})?", value):
        raise InvalidInventoryCutException()

    return Decimal(value)


def _write_line(stream: TextIO | None, message: str) -> bool:
    if stream is None:
        return False

    line = message + "\n"

    try:
        written = stream.write(line)
        stream.flush()

    except (OSError, ValueError):
        if __name__ == "__main__" and (
            stream is sys.__stdout__ or stream is sys.__stderr__
        ):
            with suppress(OSError, ValueError), open(os.devnull, "wb") as sink:
                os.dup2(sink.fileno(), stream.fileno())

        return False

    return written == len(line)


async def cleanup_inventory(directory: Path, *, apply: bool) -> int:
    counts: Counter[str] = Counter()

    async with create_container(process="archive_cleanup") as app:
        cleanup = await app.get(InventoryCleanup)

        with closing(cleanup.scan(directory, apply=apply)) as entries:
            for entry in entries:
                counts[entry.status] += 1

                if not _write_line(sys.stdout, json.encode(entry).decode()):
                    _write_line(sys.stderr, "Cannot write cleanup report to stdout")
                    return 1

    summary = json.encode({"apply": apply, "counts": dict(counts)})
    if not _write_line(sys.stdout, summary.decode()):
        _write_line(sys.stderr, "Cannot write cleanup report to stdout")
        return 1

    return int(counts["failed"] > 0)


def main(args: Sequence[str] = ()) -> int:
    parser = ArgumentParser()
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("inspect", help="Verify an existing inventory in S3")

    cleanup = commands.add_parser(
        "cleanup",
        help="Report abandoned local inventory builds",
        allow_abbrev=False,
    )
    cleanup.add_argument("directory", type=Path, help="Parent of the local inventories")
    cleanup.add_argument(
        "--apply", action="store_true", help="Remove expired inactive builds"
    )

    build = commands.add_parser("build", help="Build a local Event Store inventory")
    build.add_argument("destination", type=Path, help="New output directory")
    build.add_argument("--cut", type=_cut, help="Exact CockroachDB logical timestamp")
    build.add_argument(
        "--previous",
        nargs=2,
        type=Path,
        metavar=("DIRECTORY", "RECEIPT"),
        help="Verify history against an earlier inventory and its trusted JSON receipt",
    )

    try:
        options = parser.parse_args(args)

        if options.command == "cleanup":
            return asyncio.run(
                cleanup_inventory(options.directory, apply=options.apply)
            )

        if options.command == "build":
            previous = None

            if options.previous:
                directory, receipt = options.previous
                previous = InventoryBaseline(directory=directory, receipt_path=receipt)

            report = asyncio.run(
                build_inventory(options.destination, cut=options.cut, previous=previous)
            )
        else:
            report = asyncio.run(inspect_inventory())

    except ConfigError:
        _write_line(sys.stderr, "Invalid archive configuration")
        return 1

    except (ArchiveException, S3Exception, LoggingConfigurationException) as error:
        _write_line(sys.stderr, f"{type(error).__name__} {error.message}")
        return 1

    if _write_line(sys.stdout, json.encode(report).decode()):
        return 0

    if options.command == "build":
        _write_line(
            sys.stderr, "Inventory files created. Cannot write receipt to stdout"
        )
    else:
        _write_line(sys.stderr, "Cannot write inventory report to stdout")

    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
