import asyncio
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import BinaryIO
from unittest.mock import patch
from uuid import UUID

import pytest
from asyncpg import PostgresError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from src.infra.adapters.archive.inventory.exception import InventoryCutExpiredException
from src.infra.adapters.archive.inventory.files import InventoryFile
from src.infra.adapters.archive.inventory.receipt import (
    InventoryBaseline,
    decode_receipt,
    version_of,
)
from src.infra.adapters.archive.settings import InventorySettings
from src.infra.db.models.base import BaseModel
from tests.factories.block_history import append, timestamp
from tests.factories.changefeed import TABLES, object_keys
from tests.factories.inventory_builder import inventory_builder
from tests.factories.inventory_pages import InventoryCutExpired, scan_heads
from tests.factories.paged_inventory import (
    export_inventory,
    write_batch,
)
from tests.factories.s3_inventory import publish, restore_inventory, storage
from tests.fixtures.changefeed import ChangefeedStand

FIRST = UUID(int=1)
SECOND = UUID(int=2)


async def expire_second_page(engine: AsyncEngine, cut: Decimal) -> None:
    async with engine.begin() as connection:
        await connection.exec_driver_sql(
            "ALTER TABLE aggregate_streams CONFIGURE ZONE USING gc.ttlseconds = 1"
        )

    async with engine.begin() as connection:
        await connection.exec_driver_sql(
            f"ALTER TABLE aggregate_streams SPLIT AT VALUES ('{SECOND}')"
        )

    async with engine.begin() as connection:
        await append(connection, FIRST, 2, 35, (("history", "1"),))
        await append(connection, SECOND, 3, 5, (("history", "2"),))

    async with asyncio.timeout(60):
        while True:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(
                    "SELECT crdb_internal.kv_enqueue_replica(range_id, 'mvccGC', true) "
                    f"FROM [SHOW RANGE FROM TABLE aggregate_streams FOR ROW ('{SECOND}')]"
                )

            try:
                async with engine.begin() as connection:
                    await connection.exec_driver_sql(
                        f"SET TRANSACTION AS OF SYSTEM TIME {cut}"
                    )
                    version = await connection.exec_driver_sql(
                        "SELECT current_version FROM aggregate_streams "
                        f"WHERE aggregate_id = '{SECOND}'"
                    )
                    assert version.scalar_one() == 2

            except DBAPIError as error:
                assert getattr(error.orig, "sqlstate", None) == "XXUUU"
                assert "must be after replica GC threshold" in str(error.orig)
                return

            await asyncio.sleep(0.5)


async def test_builder_aborts_when_a_later_page_expires(
    changefeed_stand: ChangefeedStand, tmp_path: Path
) -> None:
    engine = create_async_engine(changefeed_stand.database)

    try:
        async with engine.begin() as connection:
            await connection.run_sync(
                BaseModel.metadata.create_all, tables=list(TABLES)
            )
            await append(connection, FIRST, 1, 1, (("history", "1"),))
            await append(connection, SECOND, 1, 2, (("history", "2"),))

        builder = inventory_builder(
            engine, InventorySettings(page_size=1, buffer_bytes=1)
        )
        target = tmp_path / "inventory"
        cut = await timestamp(engine)
        initial = tmp_path / "initial"
        first = await builder.build(initial, cut=cut)
        baseline = InventoryBaseline(
            directory=initial,
            receipt_path=initial / "receipt.json",
        )
        original = InventoryFile._write
        writes = 0

        async def expire(file: InventoryFile, data: bytes) -> None:
            nonlocal writes
            await original(file, data)
            writes += 1

            if writes == 2:
                await expire_second_page(engine, cut)

        before = set(tmp_path.iterdir())
        with (
            patch.object(InventoryFile, "_write", expire),
            pytest.raises(InventoryCutExpiredException) as failure,
        ):
            await builder.build(target, cut=cut)

        assert failure.value.cut == cut
        assert isinstance(failure.value.__cause__, (DBAPIError, PostgresError))
        assert writes == 2
        assert set(tmp_path.iterdir()) == before

        assert decode_receipt(baseline.receipt_path.read_bytes()) == first

        fresh = await builder.build(target, previous=baseline)
        assert fresh.compared_to == version_of(first)
        assert fresh.cut > cut
        reference = await export_inventory(engine, fresh.cut, tmp_path / "reference")
        assert fresh.heads == reference.heads
        assert fresh.blocks == reference.blocks

    finally:
        await engine.dispose()


async def test_cut_expires_during_resize_and_restart_uses_one_fresh_cut(
    changefeed_stand: ChangefeedStand, tmp_path: Path
) -> None:
    engine = create_async_engine(changefeed_stand.database)
    endpoint = changefeed_stand.endpoint
    bucket = endpoint.rsplit("/", 1)[0] + "/guildreceipts/"
    checkpoint = bucket + "latest.json"
    target = tmp_path / "next"

    try:
        async with engine.begin() as connection:
            await connection.run_sync(BaseModel.metadata.create_all)
            await append(connection, FIRST, 1, 1, (("history", "1"),))
            await append(connection, SECOND, 1, 1, (("history", "2"),))

        initial = await export_inventory(
            engine, await timestamp(engine), tmp_path / "first"
        )
        async with storage(endpoint) as client:
            (await client.put("")).raise_for_status()
            (await client.put(bucket)).raise_for_status()
            await publish(client, initial, checkpoint, initialize=True)
            committed = (await client.get(checkpoint)).content
            keys = await object_keys(client)

        async with engine.begin() as connection:
            await append(connection, SECOND, 2, 2, (("history", "2"),))

        cut = await timestamp(engine)
        before = set(tmp_path.iterdir())
        writes = []

        async def pause(file: BinaryIO, data: bytes) -> None:
            await write_batch(file, data)
            writes.append(Path(file.name).name)
            if writes == ["heads", "blocks"]:
                assert not target.exists()
                await expire_second_page(engine, cut)

        with (
            patch("tests.factories.paged_inventory.write_batch", pause),
            pytest.raises(InventoryCutExpired) as failure,
        ):
            await export_inventory(
                engine,
                cut,
                target,
                previous=initial,
                block_size=64,
                page_size=1,
                batch_size=1,
            )

        assert failure.value.cut == cut
        assert isinstance(failure.value.__cause__, DBAPIError)
        assert writes == ["heads", "blocks"]
        assert set(tmp_path.iterdir()) == before

        async with storage(endpoint) as client:
            assert (await client.get(checkpoint)).content == committed
            assert await object_keys(client) == keys
            previous = await restore_inventory(client, checkpoint, tmp_path / "base")
            assert previous == replace(initial, directory=previous.directory)
            assert (previous.size, previous.layout_revision) == (32, 0)

            with pytest.raises(InventoryCutExpired):
                await export_inventory(engine, cut, target, previous=previous)

            with pytest.raises(InventoryCutExpired):
                async with scan_heads(engine, cut, page_size=1):
                    pytest.fail("Expired cut completed the header scan")

            assert (await client.get(checkpoint)).content == committed
            assert not target.exists()

            fresh = await timestamp(engine)
            assert fresh > cut
            incremental = await export_inventory(
                engine, fresh, tmp_path / "incremental", previous=previous
            )
            full = await export_inventory(engine, fresh, tmp_path / "full")
            assert incremental == replace(full, directory=incremental.directory)

            retry = await export_inventory(
                engine, fresh, target, previous=previous, block_size=64, page_size=2
            )
            rebuilt = await export_inventory(
                engine, fresh, tmp_path / "rebuilt", block_size=64
            )
            assert retry == replace(rebuilt, directory=target)
            assert retry.heads == incremental.heads
            assert retry.blocks != incremental.blocks

            await publish(client, retry, checkpoint)
            restored = await restore_inventory(client, checkpoint, tmp_path / "final")
            assert restored == replace(rebuilt, directory=restored.directory)
            assert (restored.size, restored.layout_revision) == (64, 1)
    finally:
        await engine.dispose()
