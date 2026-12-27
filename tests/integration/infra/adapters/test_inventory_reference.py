from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest
from httpx2 import AsyncClient
from msgspec import json
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.archive.exception import InventoryReferenceMismatchException
from src.infra.adapters.archive.inventory.checkpoint import (
    InventoryCheckpoint,
    inventory_directory,
)
from src.infra.adapters.archive.inventory.files import InventoryFile
from src.infra.adapters.archive.inventory.reader import InventoryReader
from src.infra.adapters.archive.inventory.receipt import version_of
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.archive import bound_checkpoint
from tests.factories.block_history import append
from tests.factories.inventory_builder import inventory_builder, save_receipt
from tests.factories.inventory_checkpoint import inventory_scope
from tests.factories.s3_inventory import storage
from tests.fixtures.changefeed import enable_versioning


async def upload_files(
    client: AsyncClient,
    pointer: InventoryCheckpoint,
    directory: Path,
) -> None:
    for part in ("heads", "blocks"):
        response = await client.put(
            f"{inventory_directory(pointer)}/{part}",
            content=(directory / part).read_bytes(),
        )
        response.raise_for_status()


@pytest.mark.parametrize("change", ["none", "generation", "rewrite", "baseline"])
async def test_comparison_is_bound_to_the_previously_selected_checkpoint(
    inventory_engine: AsyncEngine,
    inventory_archive: tuple[str, str],
    archive_config: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", str(archive_config))
    endpoint, key = inventory_archive
    directory = tmp_path / "source"
    stream = UUID(int=7)
    sequences = (("history", "1"),)

    async with inventory_engine.begin() as connection:
        await append(connection, stream, 1, 35, sequences)

    builder = inventory_builder(inventory_engine, InventorySettings())
    first = await builder.build(directory)
    previous = save_receipt(directory, first)

    if change == "rewrite":
        async with storage(key.rsplit("/", 1)[0]) as receipts:
            await enable_versioning(receipts)

    async with (
        storage(endpoint) as client,
        create_container(process="archive") as app,
        app() as request,
    ):
        reader = await request.get(InventoryReader)
        pointer = bound_checkpoint(first, inventory_scope(client, key))
        await upload_files(client, pointer, directory)
        initial = await client.put(key, content=json.encode(pointer))
        initial.raise_for_status()

        report = await reader.inspect()
        assert report.format_version == 5
        assert report.files_verified and report.scope_verified
        assert report.generation == pointer.generation

        reference = await reader.read_reference(version_of(first))
        assert reference.checkpoint == pointer
        assert reference.etag == initial.headers["etag"]
        assert reference.version_id == initial.headers.get("x-amz-version-id")

        if change == "baseline":
            stale = await builder.build(tmp_path / "other")
            assert stale.cut > first.cut
            assert stale.heads == first.heads and stale.blocks == first.blocks
            previous = save_receipt(tmp_path / "other", stale)

        async with inventory_engine.begin() as connection:
            await append(connection, stream, 36, 36, sequences)

        published = initial
        write = InventoryFile._write

        async def change_during_build(file: InventoryFile, data: bytes) -> None:
            nonlocal published
            await write(file, data)

            if change not in ("generation", "rewrite") or published is not initial:
                return

            next_pointer = pointer
            if change == "generation":
                next_pointer = replace(pointer, generation=UUID(int=8))
                await upload_files(client, next_pointer, directory)

            published = await client.put(key, content=json.encode(next_pointer))
            published.raise_for_status()

        with patch.object(InventoryFile, "_write", change_during_build):
            candidate = await builder.build(tmp_path / "next", previous=previous)

        if change == "rewrite":
            assert published.headers["etag"] == reference.etag
            assert published.headers["x-amz-version-id"] != reference.version_id

        if change == "none":
            await reader.confirm_reference(reference, candidate)
        else:
            with pytest.raises(InventoryReferenceMismatchException):
                await reader.confirm_reference(reference, candidate)

        after = await client.get(key)
        assert after.headers["etag"] == published.headers["etag"]
        assert after.headers.get("x-amz-version-id") == published.headers.get(
            "x-amz-version-id"
        )
        assert after.content == json.encode(
            replace(pointer, generation=UUID(int=8))
            if change == "generation"
            else pointer
        )
