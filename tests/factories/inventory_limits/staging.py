from contextlib import ExitStack
from decimal import Decimal
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.infra.adapters.archive.inventory.local.staging import InventoryStaging

STAGING_CUT = Decimal("1798378576798123456.0000000007")


def abandoned_inventory(parent: Path) -> Path:
    with (
        patch(
            "src.infra.adapters.archive.inventory.local.staging.TemporaryDirectory",
            partial(TemporaryDirectory, delete=False),
        ),
        ExitStack() as stack,
    ):
        staging = InventoryStaging.open(parent, stack)
        staging.prepare(STAGING_CUT)
        (staging.pending / "heads").write_bytes(b"partial")
        (staging.pending / "blocks").touch()

        return staging.pending.parent
