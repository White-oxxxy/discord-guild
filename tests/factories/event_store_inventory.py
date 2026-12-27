import json
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from tests.factories.changefeed import TABLES


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class TableInventory:
    name: str
    count: int
    digest: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SourceInventory:
    cut: Decimal
    tables: tuple[TableInventory, ...]


async def inventory(connection: AsyncConnection) -> tuple[TableInventory, ...]:
    tables = []

    for table in TABLES:
        statement = select(table).order_by(*table.primary_key.columns)
        digest = sha256()
        count = 0

        async with connection.stream(statement) as rows:
            async for row in rows.mappings():
                encoded = json.dumps(
                    dict(row),
                    default=str,
                    sort_keys=True,
                    separators=(",", ":"),
                    allow_nan=False,
                )
                digest.update(encoded.encode())
                digest.update(b"\n")
                count += 1

        tables.append(
            TableInventory(name=table.name, count=count, digest=digest.hexdigest())
        )

    return tuple(tables)


async def capture(source: AsyncEngine, cut: Decimal) -> SourceInventory:
    async with source.begin() as connection:
        await connection.exec_driver_sql(f"SET TRANSACTION AS OF SYSTEM TIME {cut}")
        return SourceInventory(cut=cut, tables=await inventory(connection))


async def verify_inventory(
    connection: AsyncConnection, expected: SourceInventory, cut: Decimal
) -> None:
    assert expected.cut == cut, "Different recovery cut"
    actual = await inventory(connection)

    for original, restored in zip(expected.tables, actual, strict=True):
        assert original.name == restored.name
        assert original.count == restored.count, f"Incomplete table {original.name}"
        assert original.digest == restored.digest, f"Changed content in {original.name}"
