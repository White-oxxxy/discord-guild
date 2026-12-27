import json
from uuid import UUID

import pytest
from msgspec import json as msgspec_json

from src.infra.adapters.archive.exception import InvalidInventoryCheckpointException
from src.infra.adapters.archive.inventory.checkpoint import decode_checkpoint
from src.infra.adapters.archive.inventory.validator import InventoryCheckpointValidator
from tests.factories.archive import (
    SCOPE,
    archive_checkpoint,
    archive_receipt,
    bound_checkpoint,
)
from tests.factories.inventory_checkpoint import encode_checkpoint


@pytest.mark.parametrize(
    ("version", "changes"),
    [
        (1, {"generation": "bad-id"}),
        (1, {"generation": str(UUID(int=0))}),
        (1, {"size": True}),
        (1, {"size": 16}),
        (1, {"layout_revision": 1}),
        (1, {"format_version": True}),
        (1, {"format_version": 0}),
        (1, {"format_version": 5}),
        (1, {"writer_id": str(UUID(int=3))}),
        (1, {"scope": None}),
        (1, {"scope": "0" * 64}),
        (1, {"cut": "NaN"}),
        (1, {"cut": "Infinity"}),
        (1, {"cut": "0", "last_full_cut": None}),
        (1, {"cut": "9223372036854775808"}),
        (1, {"cut": "1798378576798123456.00000000001"}),
        (1, {"last_full_cut": "1798378576798123456.0000000002"}),
        (1, {"last_full_cut": "NaN"}),
        (1, {"heads": "0" * 63}),
        (1, {"blocks": "G" * 64}),
        (2, {"size": 0}),
        (2, {"size": 32, "layout_revision": 0}),
        (2, {"layout_revision": -1}),
        (2, {"scope": None, "last_full_cut": None}),
        (2, {"writer_id": str(UUID(int=1))}),
        (3, {"writer_id": None}),
        (3, {"writer_id": str(UUID(int=0))}),
        (3, {"heartbeat_id": str(UUID(int=4))}),
        (4, {"writer_id": None}),
        (4, {"heartbeat_id": None}),
        (4, {"heartbeat_id": str(UUID(int=0))}),
        (4, {"heartbeat_id": str(UUID(int=2))}),
        (4, {"origin": {"cluster_id": str(UUID(int=7)), "database_id": 104}}),
        (4, {"stream_origins": "a" * 64}),
    ],
)
def test_invalid_checkpoint(version: int, changes: dict[str, object]) -> None:
    data = json.loads(encode_checkpoint(archive_checkpoint(version)))
    document = bytearray(json.dumps(data | changes).encode())

    with pytest.raises(InvalidInventoryCheckpointException):
        checkpoint = decode_checkpoint(document)
        InventoryCheckpointValidator.validate(checkpoint, SCOPE)


@pytest.mark.parametrize(
    ("epoch", "window"),
    [
        (1, None),
        (0, {"open_epoch": 0}),
        (0, {"open_epoch": 10**20}),
        (-1, {"open_epoch": 1}),
        (2, {"open_epoch": 1}),
        (0, {"open_epoch": 1, "protected": str(UUID(int=7))}),
        (1, {"open_epoch": 1, "delete_after": "2026-12-28T15:00:00"}),
    ],
)
def test_invalid_cleanup_window(epoch: int, window: dict[str, object] | None) -> None:
    data = json.loads(encode_checkpoint(archive_checkpoint(4)))
    data["upload_epoch"] = epoch

    if window is not None:
        data["cleanup"] = {"protected": data["generation"]} | window

    with pytest.raises(InvalidInventoryCheckpointException):
        checkpoint = decode_checkpoint(bytearray(json.dumps(data).encode()))
        InventoryCheckpointValidator.validate(checkpoint, SCOPE)


@pytest.mark.parametrize("document", [b"\xff", b"[]", b"{", b"{}", b"[" * 1200])
def test_malformed_checkpoint(document: bytes) -> None:
    with pytest.raises(InvalidInventoryCheckpointException):
        decode_checkpoint(bytearray(document))


def test_ambiguous_checkpoint_format() -> None:
    data = encode_checkpoint(archive_checkpoint())
    document = bytearray(b'{"format_version":5,' + data[1:])

    with pytest.raises(InvalidInventoryCheckpointException):
        decode_checkpoint(document)


@pytest.mark.parametrize(
    "change",
    [
        {"format_version": 6},
        {"origin": None},
        {"origin": {"cluster_id": str(UUID(int=7))}},
        {"origin": {"cluster_id": str(UUID(int=0)), "database_id": 104}},
        {"origin": {"cluster_id": str(UUID(int=7)), "database_id": 0}},
        {"origin": {"cluster_id": str(UUID(int=7)), "database_id": True}},
        {"stream_origins": None},
        {"stream_origins": "a" * 63},
        {"scope": None},
        {"writer_id": None},
        {"heartbeat_id": None},
        {"heartbeat_id": str(UUID(int=2))},
    ],
)
def test_invalid_bound_checkpoint(change: dict[str, object]) -> None:
    data = json.loads(msgspec_json.encode(bound_checkpoint(archive_receipt())))
    document = json.dumps(data | change).encode()

    with pytest.raises(InvalidInventoryCheckpointException):
        InventoryCheckpointValidator.validate(decode_checkpoint(document), SCOPE)
