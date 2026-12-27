from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Literal
from uuid import uuid4

from httpx2 import Response
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.factories.inventory_checkpoint import read_checkpoint
from tests.factories.inventory_cost.metrics import Traffic, transfer
from tests.factories.inventory_refresh import InventoryRefresher, RefreshStatus
from tests.factories.paged_inventory import Receipt, export_inventory
from tests.factories.s3_inventory import (
    matches_inventory,
    publish,
    restore_inventory,
    storage,
)

type RefreshMode = Literal["baseline", "cold", "warm"]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class RefreshMeasurement:
    traffic: Traffic
    selects: int
    total_ms: float


async def measure_refresh(
    engine: AsyncEngine,
    archive: tuple[str, str],
    source: Receipt,
    previous_cut: Decimal,
    expected: Receipt,
    mode: RefreshMode,
) -> RefreshMeasurement:
    endpoint, target = archive
    checkpoint = target.replace("latest.json", f"{uuid4().hex}.json")
    responses: list[Response] = []
    selects = 0

    async def record(response: Response) -> None:
        responses.append(response)

    def count(_conn, _cursor, statement: str, *_args) -> None:
        nonlocal selects
        if statement.startswith("SELECT "):
            selects += 1

    async with storage(endpoint) as client:
        worker = InventoryRefresher(engine=engine, client=client, checkpoint=checkpoint)
        first = source if mode == "warm" else replace(source, cut=previous_cut)
        await publish(client, first, checkpoint, initialize=True)
        if mode == "warm":
            assert await worker.refresh(previous_cut) == RefreshStatus.ADVANCED

        pointer, _ = await read_checkpoint(client, checkpoint)
        assert pointer.cut == previous_cut and matches_inventory(pointer, source)
        changed = not matches_inventory(pointer, expected)

        client.event_hooks["response"].append(record)
        event.listen(engine.sync_engine, "before_cursor_execute", count)
        try:
            start = perf_counter()
            if mode == "baseline":
                with TemporaryDirectory() as folder:
                    root = Path(folder)
                    base = await restore_inventory(client, checkpoint, root / "base")
                    current = await export_inventory(
                        engine, expected.cut, root / "current", previous=base
                    )
                    await publish(client, current, checkpoint)
            else:
                status = await worker.refresh(expected.cut)
                assert status == (
                    RefreshStatus.PUBLISHED if changed else RefreshStatus.ADVANCED
                )
            total_ms = (perf_counter() - start) * 1000
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", count)
            client.event_hooks["response"].remove(record)

        traffic = transfer(responses)
        latest, _ = await read_checkpoint(client, checkpoint)
        if changed or mode == "baseline":
            assert latest.generation != pointer.generation
            assert (traffic.gets, traffic.puts, traffic.not_modified) == (4, 3, 0)
        else:
            assert latest == replace(pointer, cut=expected.cut)
            assert (traffic.gets, traffic.puts) == (3, 1)
            assert traffic.not_modified == (2 if mode == "warm" else 0)

        with TemporaryDirectory() as folder:
            restored = await restore_inventory(
                client, checkpoint, Path(folder) / "check"
            )
            assert restored == replace(expected, directory=restored.directory)

        return RefreshMeasurement(
            traffic=traffic, selects=selects, total_ms=round(total_ms, 3)
        )
