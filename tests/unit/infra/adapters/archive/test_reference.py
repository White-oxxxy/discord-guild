import asyncio
from dataclasses import replace
from decimal import Decimal
from unittest.mock import patch
from uuid import UUID

import pytest
from msgspec import json

from src.infra.adapters.archive.exception import (
    InventoryReadException,
    InventoryReferenceMismatchException,
    InventoryReferenceUnavailableException,
    InventoryTimeoutException,
)
from src.infra.adapters.archive.inventory.checkpoint import CleanupWindow
from src.infra.adapters.archive.inventory.receipt import version_of
from tests.factories.archive import (
    archive_checkpoint,
    archive_receipt,
    bound_checkpoint,
    inventory_reader,
    s3_body,
    s3_client,
    stalled_body,
)
from tests.factories.inventory_builder import ORIGIN
from tests.factories.inventory_checkpoint import encode_checkpoint


@pytest.mark.parametrize("version", [1, 2, 3, 4])
async def test_old_checkpoints_are_for_inspection_only(version: int) -> None:
    body = s3_body(encode_checkpoint(archive_checkpoint(version)))
    client = s3_client()
    client.get_object.side_effect = [{"Body": body, "ETag": '"root"'}]

    with pytest.raises(InventoryReferenceUnavailableException):
        await inventory_reader(client).read_reference(version_of(archive_receipt()))

    body.aclose.assert_awaited_once()


@pytest.mark.parametrize("etag", [None, "", "*", 'W/"weak"', "unquoted", '"a","b"'])
async def test_reference_requires_one_strong_etag(etag: str | None) -> None:
    receipt = archive_receipt()
    body = s3_body(json.encode(bound_checkpoint(receipt)))
    client = s3_client()
    client.get_object.side_effect = [{"Body": body, "ETag": etag}]

    with pytest.raises(InventoryReferenceUnavailableException):
        await inventory_reader(client).read_reference(version_of(receipt))

    body.aclose.assert_awaited_once()


@pytest.mark.parametrize(
    "change",
    [
        {"format_version": 1, "origin": None},
        {"origin": replace(ORIGIN, database_id=105)},
        {"origin": replace(ORIGIN, cluster_id=UUID(int=8))},
        {"cut": Decimal("1798378576798123456.0000000000")},
        {"size": 64},
        {"layout_revision": 1},
        {"heads": "0" * 64},
        {"blocks": "0" * 64},
        {"stream_origins": "0" * 64},
    ],
)
async def test_previous_inventory_must_match_the_selected_version(
    change: dict[str, object],
) -> None:
    receipt = archive_receipt()
    body = s3_body(json.encode(bound_checkpoint(receipt)))
    client = s3_client()
    client.get_object.side_effect = [{"Body": body, "ETag": '"root"'}]
    previous = replace(version_of(receipt), **change)

    with pytest.raises(InventoryReferenceMismatchException):
        await inventory_reader(client).read_reference(previous)

    client.get_object.assert_awaited_once_with(
        Bucket="guild-receipts", Key="latest.json"
    )
    body.aclose.assert_awaited_once()


@pytest.mark.parametrize(
    "part",
    [
        "generation",
        "writer_id",
        "heartbeat_id",
        "last_full_cut",
        "cleanup",
        "etag",
        "version_id",
    ],
)
async def test_changed_reference_invalidates_comparison_even_for_same_files(
    part: str,
) -> None:
    receipt = archive_receipt()
    pointer = bound_checkpoint(receipt)

    if part in ("generation", "writer_id", "heartbeat_id"):
        changed = replace(pointer, **{part: UUID(int=8)})
    elif part == "last_full_cut":
        changed = replace(pointer, last_full_cut=None)
    elif part == "cleanup":
        window = CleanupWindow(open_epoch=1, protected=pointer.generation)
        changed = replace(pointer, cleanup=window)
    else:
        changed = pointer

    client = s3_client()
    client.get_object.side_effect = [
        {"Body": s3_body(json.encode(pointer)), "ETag": '"root"', "VersionId": "v1"},
        {
            "Body": s3_body(json.encode(changed)),
            "ETag": '"next"' if part == "etag" else '"root"',
            "VersionId": "v2" if part == "version_id" else "v1",
        },
    ]

    archive = inventory_reader(client)
    previous = version_of(receipt)
    reference = await archive.read_reference(previous)
    result = replace(receipt, compared_to=previous, cut=previous.cut + 1)

    with pytest.raises(InventoryReferenceMismatchException):
        await archive.confirm_reference(reference, result)

    assert client.get_object.await_count == 2
    client.put_object.assert_not_awaited()


async def test_build_without_comparison_cannot_confirm_a_reference() -> None:
    receipt = archive_receipt()
    client = s3_client()
    body = s3_body(json.encode(bound_checkpoint(receipt)))
    client.get_object.side_effect = [{"Body": body, "ETag": '"root"'}]
    archive = inventory_reader(client)
    reference = await archive.read_reference(version_of(receipt))

    with pytest.raises(InventoryReferenceMismatchException):
        await archive.confirm_reference(reference, receipt)

    client.get_object.assert_awaited_once()


async def test_reference_timeout_closes_checkpoint_without_loading_files() -> None:
    body = stalled_body()
    client = s3_client(body)

    with (
        patch("asyncio.timeout", return_value=asyncio.timeout(0)),
        pytest.raises(InventoryTimeoutException) as failure,
    ):
        await inventory_reader(client).read_reference(version_of(archive_receipt()))

    assert failure.value.part == "checkpoint"
    client.get_object.assert_awaited_once()
    body.aclose.assert_awaited_once()


async def test_failed_confirmation_does_not_fall_back_to_the_first_read() -> None:
    receipt = archive_receipt()
    previous = version_of(receipt)
    result = replace(receipt, compared_to=previous, cut=previous.cut + 1)
    first = s3_body(json.encode(bound_checkpoint(receipt)))
    client = s3_client()
    client.get_object.side_effect = [
        {"Body": first, "ETag": '"root"'},
        ConnectionError("interrupted"),
    ]
    archive = inventory_reader(client)
    reference = await archive.read_reference(previous)

    with pytest.raises(InventoryReadException) as failure:
        await archive.confirm_reference(reference, result)

    assert failure.value.part == "checkpoint"
    assert client.get_object.await_count == 2
    client.put_object.assert_not_awaited()
