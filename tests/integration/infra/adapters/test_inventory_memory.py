import json
import os
from dataclasses import asdict
from pathlib import Path
from uuid import UUID

import pytest
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.archive.inventory.receipt import version_of
from src.infra.adapters.archive.settings import InventorySettings
from src.infra.db.models.event_store import DomainEventModel
from tests.factories.block_history import append
from tests.factories.inventory_builder import inventory_builder, save_receipt
from tests.factories.inventory_limits.memory import InventoryMemoryCase, measure_memory

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_INVENTORY_LIMITS") != "1" or bool(os.getenv("TEST_COCKROACH_URL")),
    reason="Inventory measurements use only a temporary database",
)


@pytest.mark.parametrize(
    ("count", "payload_bytes", "small_prefix", "repetitions"),
    [
        (64, 8192, 0, 1),
        (64, 524288, 0, 1),
        (128, 524288, 0, 3),
        (96, 524288, 8, 1),
        (144, 524288, 80, 1),
    ],
)
async def test_inventory_memory(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
    count: int,
    payload_bytes: int,
    small_prefix: int,
    repetitions: int,
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, count, (("history", "1"),))

    for start in range(1, count + 1, 8):
        size = 8192 if start <= small_prefix else payload_bytes

        async with engine.begin() as connection:
            await connection.execute(
                update(DomainEventModel)
                .where(DomainEventModel.aggregate_version.between(start, start + 7))
                .values(payload={"body": "x" * size})
            )

    initial = tmp_path / "initial"
    builder = inventory_builder(engine, InventorySettings(page_size=4))
    receipt = await builder.build(initial)
    previous = save_receipt(initial, receipt)
    baseline_reads = None

    modes = ((True, 64), (False, 64), (False, 8))

    for iteration in range(repetitions):
        for fixed, page_size in modes[iteration:] + modes[:iteration]:
            settings = InventorySettings(page_size=page_size)
            case = InventoryMemoryCase(
                url=engine.url,
                settings=settings,
                destination=tmp_path / f"page-{iteration}-{page_size}-{fixed}",
                previous=previous,
                cut=receipt.cut,
                fixed_limit=fixed,
            )
            result, sample = await measure_memory(case)

            assert version_of(result) == version_of(receipt) == result.compared_to
            assert sample.event_selects > 0
            assert sample.fetched >= sample.encoded >= count
            assert 0 < sample.largest_fetch <= page_size
            assert (
                0 < sample.largest_payload_bytes <= sample.largest_fetch * payload_bytes
            )

            if fixed:
                baseline_reads = sample.fetched

            else:
                assert baseline_reads is not None
                assert sample.fetched <= baseline_reads

                if small_prefix <= 8 or page_size == 8:
                    assert sample.fetched == count
                    assert sample.largest_payload_bytes <= settings.max_page_bytes
                else:
                    assert sample.fetched - count < page_size
                    assert sample.encoded - count <= 1

            print(
                json.dumps(
                    {
                        "iteration": iteration,
                        "events": count,
                        "payload_bytes": payload_bytes,
                        "small_prefix": small_prefix,
                        "fixed_limit": fixed,
                        "page_size": page_size,
                        "repeated_reads": sample.fetched - count,
                        "boundary_rows": sample.encoded - count,
                        **asdict(sample),
                    }
                )
            )
