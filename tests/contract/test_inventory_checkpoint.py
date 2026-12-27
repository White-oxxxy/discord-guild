from dataclasses import asdict, replace
from datetime import UTC, datetime

import pytest

from src.infra.adapters.archive.inventory.checkpoint import (
    decode_checkpoint,
    inventory_directory,
    inventory_scope,
)
from src.infra.adapters.archive.inventory.validator import InventoryCheckpointValidator
from tests.factories.archive import (
    SCOPE,
    archive_checkpoint,
    archive_receipt,
    bound_checkpoint,
)
from tests.factories.inventory_checkpoint import (
    CleanupWindow,
    encode_checkpoint,
    validate_checkpoint,
)


@pytest.mark.parametrize("version", [1, 2, 3, 4])
@pytest.mark.parametrize("epoch", [0, 12])
def test_checkpoint_compatibility(version: int, epoch: int) -> None:
    scope = inventory_scope("guild-inventory", "guild-receipts", "latest.json")
    assert scope == SCOPE

    source = archive_checkpoint(version)
    if epoch:
        source = replace(
            source,
            upload_epoch=epoch,
            cleanup=CleanupWindow(
                open_epoch=epoch + 1,
                protected=source.generation,
                delete_after=datetime(2026, 12, 31, tzinfo=UTC),
            ),
        )

    validate_checkpoint(source, scope)
    checkpoint = decode_checkpoint(bytearray(encode_checkpoint(source)))
    InventoryCheckpointValidator.validate(checkpoint, scope)

    assert asdict(checkpoint) == asdict(source) | {
        "origin": None,
        "stream_origins": None,
    }
    assert inventory_directory(checkpoint) == (
        f"inventory/v1/{SCOPE}/{epoch:020d}/{source.generation}"
    )


def test_legacy_checkpoint_without_optional_fields() -> None:
    source = archive_checkpoint()
    document = bytearray(
        b'{"generation":"00000000-0000-0000-0000-000000000001",'
        b'"cut":1798378576798123456.0000000001,"size":32,'
        b'"heads":"' + source.heads.encode() + b'",'
        b'"blocks":"' + source.blocks.encode() + b'"}'
    )

    checkpoint = decode_checkpoint(document)
    InventoryCheckpointValidator.validate(checkpoint, SCOPE)

    assert checkpoint.format_version == 1
    assert checkpoint.scope is None
    assert checkpoint.last_full_cut is None
    assert checkpoint.cut == source.cut
    assert inventory_directory(checkpoint) == f"inventory/{source.generation}"


def test_source_bound_checkpoint_preserves_scope_generation_and_exact_cut() -> None:
    previous = archive_receipt()
    document = (
        b'{"format_version":5,"generation":"00000000-0000-0000-0000-000000000001",'
        b'"writer_id":"00000000-0000-0000-0000-000000000002",'
        b'"heartbeat_id":"00000000-0000-0000-0000-000000000003",'
        b'"origin":{"cluster_id":"00000000-0000-0000-0000-000000000007","database_id":104},'
        b'"cut":"1798378576798123456.0000000001","size":32,'
        b'"last_full_cut":"1798378576798123456.0000000001",'
        b'"scope":"'
        + SCOPE.encode()
        + b'","heads":"'
        + previous.heads.encode()
        + b'","blocks":"'
        + previous.blocks.encode()
        + b'","stream_origins":"'
        + b"a" * 64
        + b'"}'
    )

    checkpoint = decode_checkpoint(document)
    InventoryCheckpointValidator.validate(checkpoint, SCOPE)

    assert checkpoint == bound_checkpoint(previous)
    assert inventory_directory(checkpoint) == (
        f"inventory/v1/{SCOPE}/00000000000000000000/{checkpoint.generation}"
    )
