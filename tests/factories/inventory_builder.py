from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock
from uuid import UUID

from msgspec import json
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.archive.inventory.blocks import InventoryBlocks
from src.infra.adapters.archive.inventory.builder import InventoryBuilder
from src.infra.adapters.archive.inventory.origin import (
    InventoryOrigin,
    InventorySnapshot,
)
from src.infra.adapters.archive.inventory.receipt import (
    InventoryBaseline,
    InventoryReceipt,
)
from src.infra.adapters.archive.inventory.source import (
    ENTRIES,
    EVENTS,
    SEQUENCES,
    STREAMS,
    InventoryRow,
    InventorySourceReader,
    InventoryTable,
)
from src.infra.adapters.archive.settings import InventorySettings
from src.infra.db.factory import CockroachSessionFactory
from src.infra.db.settings import CockroachSettings

ORIGIN = InventoryOrigin(cluster_id=UUID(int=7), database_id=104)


def inventory_snapshot(cut: Decimal | None = None) -> InventorySnapshot:
    return InventorySnapshot(
        origin=ORIGIN,
        cut=cut if cut is not None else Decimal("1798378576798123456.0000000001"),
    )


def inventory_builder(
    engine: AsyncEngine,
    settings: InventorySettings,
    *,
    isolation: str = "SERIALIZABLE",
) -> InventoryBuilder:
    url = engine.url
    assert url.host and url.username and url.database

    database = CockroachSettings(
        host=url.host,
        database=url.database,
        user=url.username,
        read_isolation_level=isolation,
    )
    factory = CockroachSessionFactory(_settings=database)
    source = InventorySourceReader(
        _sessions=factory.create_read_sessionmaker(engine),
        _settings=settings,
    )

    return source_builder(source, settings)


def source_builder(
    source: InventorySourceReader,
    settings: InventorySettings,
) -> InventoryBuilder:
    return InventoryBuilder(
        _source=source,
        _settings=settings,
        _blocks=InventoryBlocks(_source=source, _settings=settings),
    )


def save_receipt(directory: Path, receipt: InventoryReceipt) -> InventoryBaseline:
    path = directory.with_name(f"{directory.name}.json")
    path.write_bytes(json.encode(receipt) + b"\n")

    return InventoryBaseline(directory=directory, receipt_path=path)


def inventory_source(*, empty_store: bool = False) -> MagicMock:
    stream = ("00000000-0000-0000-0000-000000000001",)
    empty = ("00000000-0000-0000-0000-000000000002",)
    sequence = ("history", "1")

    async def rows(
        table: InventoryTable,
        snapshot: InventorySnapshot,
    ) -> AsyncIterator[InventoryRow]:
        if empty_store:
            return

        if table is STREAMS:
            yield InventoryRow(
                owner=stream,
                number=3,
                stream=("GuildMember", "key"),
                data=b"stream\n",
                stream_created_at=datetime(2026, 12, 1, tzinfo=UTC),
            )
            yield InventoryRow(
                owner=empty,
                number=0,
                stream=("GuildMember", "empty"),
                data=b"empty\n",
                stream_created_at=datetime(2026, 12, 2, tzinfo=UTC),
            )

        elif table is SEQUENCES:
            yield InventoryRow(owner=sequence, number=2, stream=(), data=b"sequence\n")

        elif table is EVENTS:
            for number, data in enumerate((b"a\n", b"b\n", b"c\n"), start=1):
                yield InventoryRow(owner=stream, number=number, stream=(), data=data)

        elif table is ENTRIES:
            for number, data in enumerate((b"1\n", b"2\n"), start=1):
                yield InventoryRow(owner=sequence, number=number, stream=(), data=data)

    source = MagicMock(spec_set=InventorySourceReader)
    source.snapshot.side_effect = inventory_snapshot
    source.rows.side_effect = rows

    return source
