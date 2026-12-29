import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy import delete, make_url, update
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from src.infra.adapters.archive.inventory.exception import InventoryHistoryGapException
from src.infra.adapters.archive.inventory.receipt import decode_receipt
from src.infra.adapters.archive.settings import InventorySettings
from src.infra.db.models.event_store import (
    AggregateStreamModel,
    DomainEventModel,
    EventSequenceEntryModel,
)
from tests.factories.block_history import append
from tests.factories.inventory_builder import inventory_builder


@asynccontextmanager
async def restored_database(
    admin: asyncpg.Connection, cockroach_url: str, database: str, backup: str
) -> AsyncIterator[AsyncEngine]:
    name = f"test_{uuid4().hex}"
    engine = create_async_engine(make_url(cockroach_url).set(database=name))

    try:
        await admin.execute(
            f"RESTORE DATABASE {database} FROM LATEST IN '{backup}' "
            f"WITH new_db_name = '{name}'"
        )

        yield engine

    finally:
        await engine.dispose()


@pytest.mark.skipif(
    bool(os.getenv("TEST_COCKROACH_URL")), reason="Container-local backup only"
)
async def test_restored_inventory_matches_exact_backup_cut(
    inventory_engine: AsyncEngine, cockroach_url: str, tmp_path: Path
) -> None:
    primary = UUID(int=1)
    secondary = UUID(int=2)
    settings = InventorySettings(page_size=7)
    source = tmp_path / "source"

    async with inventory_engine.begin() as connection:
        await append(connection, primary, 1, 35, (("history", "1"),))
        await append(connection, secondary, 1, 3, ())

    receipt = await inventory_builder(inventory_engine, settings).build(source)

    async with inventory_engine.begin() as connection:
        await append(connection, primary, 36, 36, (("history", "1"),))

    database = inventory_engine.url.database
    assert database is not None
    backup = f"nodelocal://1/{uuid4().hex}"
    url = make_url(cockroach_url).set(drivername="postgresql")
    admin = await asyncpg.connect(url.render_as_string(hide_password=False))

    try:
        await admin.execute(
            f"BACKUP DATABASE {database} INTO '{backup}' AS OF SYSTEM TIME {receipt.cut}"
        )

        expected = decode_receipt((source / "receipt.json").read_bytes())
        assert expected == receipt

        async with restored_database(admin, cockroach_url, database, backup) as clean:
            actual = await inventory_builder(clean, settings).build(tmp_path / "clean")

            assert actual.origin is not None and expected.origin is not None
            assert actual.origin.database_id != expected.origin.database_id
            assert actual.heads == expected.heads
            assert actual.blocks == expected.blocks
            assert actual.stream_origins == expected.stream_origins

        async with restored_database(admin, cockroach_url, database, backup) as lost:
            async with lost.begin() as connection:
                await connection.execute(
                    delete(DomainEventModel).where(
                        DomainEventModel.aggregate_id == secondary
                    )
                )
                await connection.execute(
                    delete(AggregateStreamModel).where(
                        AggregateStreamModel.aggregate_id == secondary
                    )
                )

            missing = await inventory_builder(lost, settings).build(tmp_path / "lost")

            assert missing.heads != expected.heads
            assert missing.stream_origins != expected.stream_origins

        async with restored_database(admin, cockroach_url, database, backup) as gap:
            async with gap.begin() as connection:
                await connection.execute(
                    delete(EventSequenceEntryModel).where(
                        EventSequenceEntryModel.position == 17
                    )
                )

            with pytest.raises(InventoryHistoryGapException) as error:
                await inventory_builder(gap, settings).build(tmp_path / "gap")

            assert error.value.table == "event_sequence_entries"
            assert not (tmp_path / "gap").exists()

        async with restored_database(admin, cockroach_url, database, backup) as changed:
            async with changed.begin() as connection:
                await connection.execute(
                    update(DomainEventModel)
                    .where(
                        DomainEventModel.aggregate_id == primary,
                        DomainEventModel.aggregate_version == 17,
                    )
                    .values(payload={"changed": True})
                )

            modified = await inventory_builder(changed, settings).build(
                tmp_path / "changed"
            )

            assert modified.heads == expected.heads
            assert modified.stream_origins == expected.stream_origins
            assert modified.blocks != expected.blocks

    finally:
        await admin.close()
