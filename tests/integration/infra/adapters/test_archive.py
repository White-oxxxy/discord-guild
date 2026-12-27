import asyncio
import json
import sys
from pathlib import Path

import pytest

from src.bootstrap.archive import inspect_inventory
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.archive.exception import (
    InventoryChecksumMismatchException,
    InventoryReadException,
)
from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter
from src.infra.adapters.s3.exception import S3ObjectNotFoundException
from src.infra.adapters.s3.settings import S3Settings
from tests.factories.block_history import timestamp
from tests.factories.inventory_checkpoint import inventory_directory, read_checkpoint
from tests.factories.inventory_ownership import assign_writer
from tests.factories.inventory_refresh import InventoryRefresher
from tests.factories.s3_inventory import inventory, publish, storage
from tests.fixtures.changefeed import enable_versioning


async def test_archive_reads_existing_inventory_formats(
    inventory_refresher: InventoryRefresher,
    archive_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", str(archive_config))
    worker = inventory_refresher
    client, checkpoint = worker.client, worker.checkpoint
    initial, _ = await read_checkpoint(client, checkpoint)

    first = await inspect_inventory()

    assert first.format_version == 1
    assert first.generation == initial.generation
    assert first.cut == initial.cut
    assert first.last_full_cut is None
    assert first.scope_verified and first.files_verified

    cut = await timestamp(worker.engine)
    await worker.refresh(cut, block_size=16)
    resized, _ = await read_checkpoint(client, checkpoint)

    second = await inspect_inventory()

    assert second.format_version == 2
    assert second.generation == resized.generation
    assert second.last_full_cut == second.cut == cut
    assert second.heads_bytes > 0
    assert second.blocks_bytes > 0

    owner = await assign_writer(client, checkpoint, previous=None)
    third = await inspect_inventory()

    assert third.format_version == 3
    assert third.generation == resized.generation

    current = await assign_writer(
        client, checkpoint, previous=owner.writer_id, coordinated=True
    )
    before = await client.get(checkpoint)

    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "src.bootstrap.archive",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=30)

    assert process.returncode == 0
    assert stderr == b""
    assert json.loads(stdout) == {
        "generation": str(current.generation),
        "format_version": 4,
        "cut": str(cut),
        "last_full_cut": str(cut),
        "scope_verified": True,
        "heads_bytes": second.heads_bytes,
        "blocks_bytes": second.blocks_bytes,
        "files_verified": True,
    }

    after = await client.get(checkpoint)
    assert before.content == after.content
    assert before.headers["etag"] == after.headers["etag"]


@pytest.mark.parametrize("part", ["heads", "blocks"])
async def test_archive_rejects_replaced_or_missing_file(
    inventory_archive: tuple[str, str],
    archive_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    part: str,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", str(archive_config))
    endpoint, checkpoint = inventory_archive

    async with storage(endpoint) as client:
        await publish(
            client, inventory(tmp_path / "source", 7), checkpoint, initialize=True
        )
        pointer, _ = await read_checkpoint(client, checkpoint)
        key = f"{inventory_directory(pointer)}/{part}"

        (await client.put(key, content=b"changed")).raise_for_status()

        with pytest.raises(InventoryChecksumMismatchException) as mismatch:
            await inspect_inventory()

        assert mismatch.value.part == part

        (await client.delete(key)).raise_for_status()

        with pytest.raises(InventoryReadException) as missing:
            await inspect_inventory()

        assert missing.value.part == part
        assert isinstance(missing.value.reason, S3ObjectNotFoundException)


async def test_s3_preserves_requested_version(
    inventory_archive: tuple[str, str],
    archive_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", str(archive_config))
    endpoint, _ = inventory_archive

    async with storage(endpoint) as client:
        await enable_versioning(client)
        first = await client.put("heads", content=b"first")
        first.raise_for_status()
        version = first.headers["x-amz-version-id"]

        (await client.put("heads", content=b"next")).raise_for_status()

    async with create_container(process="archive") as app:
        adapter = await app.get(S3ObjectStorageAdapter)
        settings = await app.get(S3Settings)

        async with adapter.open_object(
            settings.bucket,
            "heads",
            version_id=version,
            max_bytes=5,
            chunk_size=2,
        ) as source:
            assert source.etag == first.headers["etag"]
            assert source.version_id == version
            assert source.size_bytes == 5
            assert b"".join([chunk async for chunk in source.chunks]) == b"first"
