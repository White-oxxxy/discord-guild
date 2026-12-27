import os
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from src.infra.adapters.archive.inventory.exception import (
    InventoryOriginMismatchException,
)
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.block_history import append
from tests.factories.inventory_builder import inventory_builder, save_receipt

pytestmark = pytest.mark.skipif(
    bool(os.getenv("TEST_COCKROACH_URL")), reason="Container-local databases only"
)


@pytest.mark.parametrize("isolation", ["SERIALIZABLE", "READ COMMITTED"])
async def test_origin_requires_only_the_inventory_readers_permissions(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
    isolation: str,
) -> None:
    role = f"reader_{uuid4().hex}"
    database = inventory_engine.url.database

    async with inventory_engine.begin() as connection:
        await append(connection, UUID(int=7), 1, 2, (("history", "1"),))
        await connection.exec_driver_sql(f"CREATE USER {role}")
        await connection.exec_driver_sql(
            f"GRANT CONNECT ON DATABASE {database} TO {role}"
        )
        await connection.exec_driver_sql(
            "GRANT SELECT ON TABLE aggregate_streams, domain_events, "
            f"event_sequences, event_sequence_entries TO {role}"
        )

    settings = InventorySettings(page_size=1)
    owner = inventory_builder(inventory_engine, settings)
    source = tmp_path / "source"
    first = await owner.build(source)
    engine = create_async_engine(inventory_engine.url.set(username=role))

    try:
        reader = inventory_builder(engine, settings, isolation=isolation)
        current = await reader.build(
            tmp_path / "verified",
            previous=save_receipt(source, first),
        )
        assert current.origin == first.origin
        assert current.heads == first.heads
        assert current.blocks == first.blocks
        assert current.stream_origins == first.stream_origins
    finally:
        await engine.dispose()


async def test_restored_database_cannot_continue_the_original_inventory(
    inventory_engine: AsyncEngine,
    cockroach_url: str,
    tmp_path: Path,
) -> None:
    async with inventory_engine.begin() as connection:
        await append(connection, UUID(int=7), 1, 35, (("history", "1"),))

    settings = InventorySettings(page_size=7)
    original = inventory_builder(inventory_engine, settings)
    directory = tmp_path / "source"
    first = await original.build(directory)
    baseline = save_receipt(directory, first)

    url = make_url(cockroach_url)
    database = inventory_engine.url.database
    restored = f"test_{uuid4().hex}"
    backup = f"nodelocal://1/{restored}"
    admin = await asyncpg.connect(
        url.set(drivername="postgresql").render_as_string(hide_password=False)
    )
    engine = create_async_engine(url.set(database=restored))

    try:
        await admin.execute(
            f"BACKUP DATABASE {database} INTO '{backup}' AS OF SYSTEM TIME {first.cut}"
        )
        await admin.execute(
            f"RESTORE DATABASE {database} FROM LATEST IN '{backup}' "
            f"WITH new_db_name = '{restored}'"
        )

        copy = inventory_builder(engine, settings, isolation="READ COMMITTED")
        clone = await copy.build(tmp_path / "copy")

        assert clone.heads == first.heads
        assert clone.blocks == first.blocks
        assert clone.stream_origins == first.stream_origins
        assert clone.origin is not None and first.origin is not None
        assert clone.origin.cluster_id == first.origin.cluster_id
        assert clone.origin.database_id != first.origin.database_id

        before = set(tmp_path.iterdir())
        with pytest.raises(InventoryOriginMismatchException):
            await copy.build(tmp_path / "rejected", previous=baseline)

        assert set(tmp_path.iterdir()) == before
        following = await original.build(tmp_path / "next", previous=baseline)
        assert following.origin == first.origin

    finally:
        await engine.dispose()
        await admin.close()


@pytest.mark.parametrize("with_rows", [False, True])
async def test_historical_name_cannot_select_a_different_database(
    inventory_engine: AsyncEngine,
    database_engine: AsyncEngine,
    tmp_path: Path,
    with_rows: bool,
) -> None:
    if with_rows:
        async with inventory_engine.begin() as connection:
            await append(connection, UUID(int=7), 1, 1, ())

    source = inventory_builder(inventory_engine, InventorySettings())
    first = await source.build(tmp_path / "initial")
    before = set(tmp_path.iterdir())
    await inventory_engine.dispose()

    name = inventory_engine.url.database
    renamed = f"test_{uuid4().hex}"

    async with database_engine.begin() as admin:
        await admin.exec_driver_sql(f"ALTER DATABASE {name} RENAME TO {renamed}")

    try:
        async with database_engine.begin() as admin:
            await admin.exec_driver_sql(f"CREATE DATABASE {name}")

        with pytest.raises(InventoryOriginMismatchException):
            await source.build(tmp_path / "rejected", cut=first.cut)

        assert set(tmp_path.iterdir()) == before

    finally:
        async with database_engine.begin() as admin:
            await admin.exec_driver_sql(f"DROP DATABASE {renamed} CASCADE")
