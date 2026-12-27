import asyncio
from dataclasses import replace
from unittest.mock import AsyncMock, call, patch
from uuid import UUID

import pytest

from src.infra.adapters.archive.exception import (
    InvalidInventoryCheckpointException,
    InventoryReadException,
    InventoryTimeoutException,
)
from src.infra.adapters.s3.exception import S3ObjectTooLargeException
from tests.factories.archive import (
    BLOCKS,
    HEADS,
    archive_checkpoint,
    inventory_reader,
    s3_body,
    s3_client,
    stalled_body,
)
from tests.factories.inventory_checkpoint import encode_checkpoint, inventory_directory


@pytest.mark.parametrize("legacy", [True, False])
async def test_single_checkpoint_get_selects_both_files(legacy: bool) -> None:
    pointer = archive_checkpoint()
    if legacy:
        pointer = replace(pointer, scope=None, last_full_cut=None)

    directory = inventory_directory(pointer)
    checkpoint = s3_body(encode_checkpoint(pointer))
    heads = s3_body(HEADS)
    blocks = s3_body(BLOCKS)
    client = s3_client(checkpoint, heads, blocks)

    report = await inventory_reader(client).inspect()

    assert report.scope_verified is not legacy
    assert report.generation == pointer.generation
    assert report.cut == pointer.cut
    assert report.last_full_cut == pointer.last_full_cut
    assert report.files_verified
    assert (report.heads_bytes, report.blocks_bytes) == (len(HEADS), len(BLOCKS))

    assert client.mock_calls == [
        call.get_object(Bucket="guild-receipts", Key="latest.json"),
        call.get_object(Bucket="guild-inventory", Key=f"{directory}/heads"),
        call.get_object(Bucket="guild-inventory", Key=f"{directory}/blocks"),
    ]

    for body in (checkpoint, heads, blocks):
        body.aclose.assert_awaited_once()


async def test_new_generation_during_inspection_does_not_change_the_report() -> None:
    initial = archive_checkpoint(4)
    latest = replace(initial, generation=UUID(int=7))
    directory = inventory_directory(initial)
    files = {
        "latest.json": encode_checkpoint(initial),
        f"{directory}/heads": HEADS,
        f"{directory}/blocks": BLOCKS,
    }

    def get(**request: str) -> dict[str, AsyncMock]:
        data = files[request["Key"]]
        files["latest.json"] = encode_checkpoint(latest)

        return {"Body": s3_body(data)}

    client = s3_client()
    client.get_object.side_effect = get

    report = await inventory_reader(client).inspect()

    assert files["latest.json"] == encode_checkpoint(latest)
    assert report.generation == initial.generation
    assert client.get_object.await_count == 3


async def test_foreign_checkpoint_stops_before_file_access() -> None:
    pointer = replace(archive_checkpoint(4), scope="0" * 64)
    checkpoint = s3_body(encode_checkpoint(pointer))
    client = s3_client(checkpoint)

    with pytest.raises(InvalidInventoryCheckpointException):
        await inventory_reader(client).inspect()

    client.get_object.assert_awaited_once_with(
        Bucket="guild-receipts", Key="latest.json"
    )
    checkpoint.aclose.assert_awaited_once()


async def test_checkpoint_limit_stops_before_decoding() -> None:
    checkpoint = s3_body(encode_checkpoint(archive_checkpoint()))
    client = s3_client(checkpoint)

    with pytest.raises(InventoryReadException) as failure:
        await inventory_reader(client, checkpoint_limit=5).inspect()

    assert failure.value.part == "checkpoint"
    assert isinstance(failure.value.reason, S3ObjectTooLargeException)
    checkpoint.read.assert_awaited_once_with(6)
    checkpoint.aclose.assert_awaited_once()


async def test_inspection_deadline_closes_active_file() -> None:
    heads = stalled_body()
    client = s3_client(s3_body(encode_checkpoint(archive_checkpoint())), heads)

    with (
        patch("asyncio.timeout", return_value=asyncio.timeout(0)) as budget,
        pytest.raises(InventoryTimeoutException) as failure,
    ):
        await inventory_reader(client).inspect()

    budget.assert_called_once_with(120)
    assert failure.value.part == "heads"
    assert client.get_object.await_count == 2
    heads.aclose.assert_awaited_once()
