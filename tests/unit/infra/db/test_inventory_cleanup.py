from dataclasses import replace
from decimal import Decimal
from uuid import UUID

import pytest

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    CleanupWindow,
    InvalidCheckpoint,
    inventory_prefix,
    validate_checkpoint,
)
from tests.factories.inventory_cleanup import eligible
from tests.factories.stable_blocks import BLOCK

PREFIX = inventory_prefix("scope")
WINDOW = CleanupWindow(open_epoch=3, protected=UUID(int=1))
GENERATION = UUID(int=2)
OLD = f"{2:020d}/{GENERATION}"


@pytest.mark.parametrize("name", ["heads", "blocks"])
def test_only_orphan_files_in_closed_epochs_are_eligible(name: str) -> None:
    assert eligible(f"{PREFIX}{OLD}/{name}", PREFIX, WINDOW)


@pytest.mark.parametrize(
    "key",
    [
        f"{PREFIX}{0:020d}/{WINDOW.protected}/blocks",
        f"{PREFIX}{3:020d}/{GENERATION}/heads",
        f"{PREFIX}{4:020d}/{GENERATION}/blocks",
        f"{inventory_prefix('other')}{OLD}/blocks",
        f"inventory/{GENERATION}/heads",
        f"{PREFIX}2/{GENERATION}/blocks",
        f"{PREFIX}{2:020d}/not-a-uuid/heads",
        f"{PREFIX}{2:020d}/{GENERATION.hex}/heads",
        f"{PREFIX}{OLD}/meta",
        f"{PREFIX}{OLD}/extra/blocks",
        f"{PREFIX}{OLD}/blocks.bak",
    ],
)
def test_preserve_current_foreign_or_unrecognized_objects(key: str) -> None:
    assert not eligible(key, PREFIX, WINDOW)


VALID = Checkpoint(
    generation=WINDOW.protected,
    cut=Decimal("123.0000000001"),
    size=BLOCK,
    heads="a" * 64,
    blocks="b" * 64,
    scope="scope",
    upload_epoch=2,
    cleanup=WINDOW,
)


@pytest.mark.parametrize(
    "pointer",
    [
        replace(VALID, format_version=3),
        replace(VALID, size=64),
        replace(VALID, layout_revision=1),
        replace(VALID, format_version=2),
        replace(VALID, format_version=2, layout_revision=1, size=0),
        replace(VALID, format_version=2, layout_revision=1, size=True),
        replace(VALID, format_version=2, layout_revision=-1),
        replace(VALID, scope="other"),
        replace(VALID, generation=GENERATION),
        replace(VALID, cleanup=None),
        replace(VALID, upload_epoch=4),
        replace(VALID, blocks="broken"),
    ],
)
def test_invalid_checkpoint_blocks_reclamation(pointer: Checkpoint) -> None:
    with pytest.raises(InvalidCheckpoint):
        validate_checkpoint(pointer, "scope")
