import asyncio
import os
import sys
from pathlib import Path
from uuid import UUID

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from msgspec import json
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.archive import inspect_inventory
from src.infra.adapters.archive.exception import InventoryReadException
from src.infra.adapters.archive.inventory.receipt import InventoryReceipt, version_of
from src.infra.adapters.s3.exception import S3AccessDeniedException
from tests.factories.archive import BLOCKS, HEADS, archive_checkpoint
from tests.factories.block_history import append, timestamp
from tests.factories.inventory_checkpoint import encode_checkpoint, inventory_directory
from tests.factories.paged_inventory import Receipt, export_inventory
from tests.factories.s3_inventory import publish, storage


@pytest.mark.usefixtures("archive_credentials")
@pytest.mark.parametrize("deny_heads", [False, True])
async def test_archive_uses_only_permitted_gets(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    deny_heads: bool,
) -> None:
    checkpoint = archive_checkpoint(4)
    directory = inventory_directory(checkpoint)
    files = {
        "/guild-receipts/latest.json": encode_checkpoint(checkpoint),
        f"/guild-inventory/{directory}/heads": HEADS,
        f"/guild-inventory/{directory}/blocks": BLOCKS,
    }
    requests: list[tuple[str, str]] = []

    async def read_only(request: web.Request) -> web.StreamResponse:
        requests.append((request.method, request.path))

        if request.method != "GET" or request.path not in files:
            raise web.HTTPForbidden()

        if deny_heads and request.path.endswith("/heads"):
            raise web.HTTPForbidden()

        response = web.StreamResponse()
        response.enable_chunked_encoding()
        await response.prepare(request)
        await response.write(files[request.path])
        await response.write_eof()

        return response

    app = web.Application()
    app.router.add_route("*", "/{key:.*}", read_only)

    async with TestServer(app) as server:
        config_path.write_text(f"""
[logging]
[s3]
bucket = "guild-inventory"
endpoint_url = "{server.make_url("/")}"
region = "us-east-1"
[archive]
checkpoint_bucket = "guild-receipts"
checkpoint_key = "latest.json"
""")
        monkeypatch.setenv("CONFIG_PATH", str(config_path))

        if deny_heads:
            with pytest.raises(InventoryReadException) as failure:
                await inspect_inventory()

            assert failure.value.part == "heads"
            assert isinstance(failure.value.reason, S3AccessDeniedException)

        else:
            report = await inspect_inventory()

            assert report.files_verified
            assert report.generation == checkpoint.generation

    expected = [("GET", path) for path in files]
    assert requests == (expected[:2] if deny_heads else expected)


async def run_build(
    target: Path,
    *args: str,
    output: int = asyncio.subprocess.PIPE,
) -> tuple[int, bytes, bytes]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "src.bootstrap.archive",
        "build",
        str(target),
        *args,
        stdout=output,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=30)
    assert process.returncode is not None

    return process.returncode, stdout or b"", stderr


@pytest.mark.parametrize("unbuffered", [False, True])
async def test_cli_preserves_inventory_when_the_receipt_pipe_is_closed(
    inventory_engine: AsyncEngine,
    config_path: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unbuffered: bool,
) -> None:
    config_path.write_text(config_path.read_text() + "\n[logging]\n[inventory]\n")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    if unbuffered:
        monkeypatch.setenv("PYTHONUNBUFFERED", "1")
    else:
        monkeypatch.delenv("PYTHONUNBUFFERED", raising=False)

    async with inventory_engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 3, (("history", "1"),))

    cut = await timestamp(inventory_engine)
    target = tmp_path / "interrupted"
    read_fd, write_fd = os.pipe()
    os.close(read_fd)

    with os.fdopen(write_fd, "wb") as pipe:
        code, _, error = await run_build(
            target, "--cut", str(cut), output=pipe.fileno()
        )

    assert code == 1
    assert error == b"Inventory files created. Cannot write receipt to stdout\n"

    retry = tmp_path / "retry"
    code, stdout, error = await run_build(retry, "--cut", str(cut))

    assert code == 0
    assert not error
    receipt = json.decode(stdout, type=InventoryReceipt)
    assert stdout == json.encode(receipt) + b"\n"
    assert stdout == (target / "receipt.json").read_bytes()
    assert receipt.cut == cut

    for part in ("heads", "blocks", "receipt.json"):
        assert (target / part).read_bytes() == (retry / part).read_bytes()


async def test_local_build_is_readable_as_an_existing_inventory(
    inventory_engine: AsyncEngine,
    inventory_archive: tuple[str, str],
    archive_config: Path,
    config_path: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 35, (("history", "1"),))

    cut = await timestamp(engine)

    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 36, 37, (("history", "1"),))

    config_path.write_text(
        config_path.read_text()
        + """
[logging]

[inventory]
page_size = 3
block_size = 16
"""
    )
    target = tmp_path / "local inventory"

    with monkeypatch.context() as environment:
        environment.setenv("CONFIG_PATH", str(config_path))
        environment.delenv("AWS_ACCESS_KEY_ID")
        environment.delenv("AWS_SECRET_ACCESS_KEY")

        code, stdout, stderr = await run_build(target, "--cut", str(cut))

    assert code == 0
    assert stderr == b""
    built = json.decode(stdout, type=InventoryReceipt)
    reference = await export_inventory(
        engine, cut, tmp_path / "expected", block_size=16
    )

    assert built.cut == cut
    assert built.heads == reference.heads
    assert built.blocks == reference.blocks

    source = Receipt(
        directory=target,
        cut=built.cut,
        size=built.size,
        layout_revision=built.layout_revision,
        heads=built.heads,
        blocks=built.blocks,
    )
    endpoint, checkpoint = inventory_archive
    async with storage(endpoint) as client:
        await publish(client, source, checkpoint, initialize=True)

    monkeypatch.setenv("CONFIG_PATH", str(archive_config))
    report = await inspect_inventory()

    assert report.format_version == 2
    assert report.cut == cut
    assert report.last_full_cut is None
    assert report.files_verified and report.scope_verified
    assert report.heads_bytes == built.heads_bytes
    assert report.blocks_bytes == built.blocks_bytes


async def test_cli_compares_with_saved_receipt_before_publishing_directory(
    inventory_engine: AsyncEngine,
    config_path: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path.write_text(config_path.read_text() + "\n[logging]\n[inventory]\n")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)

    stream = UUID(int=1)
    async with inventory_engine.begin() as connection:
        await append(connection, stream, 1, 31, (("history", "1"),))

    directory = tmp_path / "previous inventory"
    receipt = tmp_path / "trusted receipt.json"
    code, stdout, stderr = await run_build(directory)
    assert code == 0
    assert not stderr
    receipt.write_bytes(stdout)

    initial = json.decode(stdout, type=InventoryReceipt)
    assert initial.compared_to is None

    async with inventory_engine.begin() as connection:
        await append(connection, stream, 32, 34, (("history", "1"),))

    args = ("--previous", str(directory), str(receipt))
    code, stdout, stderr = await run_build(tmp_path / "current", *args)
    assert code == 0
    assert not stderr

    current = json.decode(stdout, type=InventoryReceipt)
    assert stdout == (tmp_path / "current" / "receipt.json").read_bytes()
    assert current.compared_to == version_of(initial)
    assert current.cut > initial.cut
    assert current.layout_revision == initial.layout_revision
    assert current.blocks != initial.blocks

    (directory / "blocks").rename(directory / "unavailable")
    rejected = tmp_path / "rejected"
    code, stdout, stderr = await run_build(rejected, *args)

    assert code == 1
    assert not stdout
    assert b"InventoryBaselineReadException" in stderr
    assert b"blocks" in stderr
    assert b"Traceback" not in stderr
    assert str(directory).encode() not in stderr
    assert not rejected.exists()
