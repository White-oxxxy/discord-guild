from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from asyncpg import InterfaceError, PostgresError
from sqlalchemy import (
    Numeric,
    RowMapping,
    Select,
    Table,
    bindparam,
    column,
    func,
    select,
    table,
    text,
    tuple_,
)
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.archive.inventory.codec import encode_record
from src.infra.adapters.archive.inventory.exception import (
    InvalidInventoryCutException,
    InventoryCutExpiredException,
    InventoryLimitExceededException,
    InventoryOriginMismatchException,
    InventorySourceException,
)
from src.infra.adapters.archive.inventory.origin import (
    InventoryOrigin,
    InventorySnapshot,
)
from src.infra.adapters.archive.inventory.validator import valid_cut, valid_origin
from src.infra.adapters.archive.settings import InventorySettings
from src.infra.db.models.base import BaseModel
from src.infra.db.models.event_store import (
    AggregateStreamModel,
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)
from src.infra.db.session import ReadSession

_SET_CUT = text("SET TRANSACTION AS OF SYSTEM TIME :cut").bindparams(
    bindparam("cut", type_=Numeric(30, 10))
)
_DATABASES = table("pg_database", column("datname"), column("oid"), schema="pg_catalog")
_CLUSTER_ID = func.crdb_internal.cluster_id()
_ORIGIN = select(_CLUSTER_ID, _DATABASES.c.oid).where(
    _DATABASES.c.datname == func.current_database()
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryTable:
    table: Table
    owner: tuple[str, ...]
    number: str
    is_head: bool = False
    stream: tuple[str, ...] = ()


STREAMS = InventoryTable(
    table=BaseModel.metadata.tables[AggregateStreamModel.__tablename__],
    owner=("aggregate_id",),
    number="current_version",
    is_head=True,
    stream=("aggregate_type", "stream_key"),
)
EVENTS = InventoryTable(
    table=BaseModel.metadata.tables[DomainEventModel.__tablename__],
    owner=STREAMS.owner,
    number="aggregate_version",
)

SEQUENCES = InventoryTable(
    table=BaseModel.metadata.tables[EventSequenceModel.__tablename__],
    owner=("sequence_name", "sequence_key"),
    number="last_position",
    is_head=True,
)
ENTRIES = InventoryTable(
    table=BaseModel.metadata.tables[EventSequenceEntryModel.__tablename__],
    owner=SEQUENCES.owner,
    number="position",
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryRow:
    owner: tuple[str, ...]
    number: int
    stream: tuple[str, ...]
    data: bytes
    stream_created_at: datetime | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryPage:
    rows: list[InventoryRow]
    cursor: tuple[object, ...] | None
    largest_row_bytes: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventorySourceReader:
    _sessions: async_sessionmaker[ReadSession]
    _settings: InventorySettings

    @staticmethod
    async def _origin(session: ReadSession) -> InventoryOrigin:
        row = (await session.execute(_ORIGIN)).one_or_none()

        if row is None:
            raise InventorySourceException()

        origin = InventoryOrigin(cluster_id=row[0], database_id=row[1])
        if not valid_origin(origin):
            raise InventorySourceException()

        return origin

    async def snapshot(self, cut: Decimal | None = None) -> InventorySnapshot:
        try:
            async with self._sessions.begin() as session:
                if cut is None:
                    await session.connection(
                        execution_options={"isolation_level": "SERIALIZABLE"}
                    )
                    cut = await session.scalar(
                        text("SELECT cluster_logical_timestamp()")
                    )

                origin = await self._origin(session)

        except (SQLAlchemyError, PostgresError, InterfaceError, OSError) as error:
            raise InventorySourceException() from error

        if not isinstance(cut, Decimal) or not valid_cut(cut):
            raise InvalidInventoryCutException()

        return InventorySnapshot(origin=origin, cut=cut)

    async def confirm(self, snapshot: InventorySnapshot) -> None:
        current = await self.snapshot(snapshot.cut)

        if current.origin != snapshot.origin:
            raise InventoryOriginMismatchException()

    async def rows(
        self,
        source: InventoryTable,
        snapshot: InventorySnapshot,
    ) -> AsyncIterator[InventoryRow]:
        if not valid_cut(snapshot.cut):
            raise InvalidInventoryCutException()

        keys = source.owner if source.is_head else (*source.owner, source.number)
        columns = tuple(source.table.c[name] for name in keys)
        query = select(source.table).order_by(*columns)
        limit = 1 if source is EVENTS else self._settings.page_size
        cursor = None

        while True:
            statement = query

            if cursor is not None:
                statement = query.where(tuple_(*columns) > tuple_(*cursor))

            page = await self._read_page(source, snapshot, statement, keys, limit)

            for row in page.rows:
                yield row

            if page.cursor is None:
                return

            cursor = page.cursor
            limit = min(
                self._settings.page_size,
                limit * self._settings.page_growth_factor,
                self._settings.max_page_bytes // page.largest_row_bytes,
            )
            page.rows.clear()

    async def _read_page(
        self,
        source: InventoryTable,
        snapshot: InventorySnapshot,
        statement: Select,
        keys: tuple[str, ...],
        limit: int,
    ) -> InventoryPage:
        limited = statement.limit(limit).subquery()
        matches = _ORIGIN.where(
            _CLUSTER_ID == snapshot.origin.cluster_id,
            _DATABASES.c.oid == snapshot.origin.database_id,
        )
        query = (
            select(limited)
            .where(matches.exists())
            .order_by(*(limited.c[key] for key in keys))
        )

        try:
            async with self._sessions.begin() as session:
                await session.execute(_SET_CUT, {"cut": snapshot.cut})
                result = await session.stream(query)

                try:
                    page = await self._collect(source, result.mappings(), keys, limit)
                finally:
                    await result.close()

                if not page.rows and await self._origin(session) != snapshot.origin:
                    raise InventoryOriginMismatchException()

                return page

        except (DBAPIError, PostgresError) as error:
            cause = error.orig if isinstance(error, DBAPIError) else error
            state = getattr(cause, "sqlstate", None)

            if state == "XXUUU" and "must be after replica GC threshold" in str(cause):
                raise InventoryCutExpiredException(cut=snapshot.cut) from error

            raise InventorySourceException() from error

        except (SQLAlchemyError, InterfaceError, OSError, ValueError) as error:
            raise InventorySourceException() from error

    async def _collect(
        self,
        source: InventoryTable,
        result: AsyncIterator[RowMapping],
        keys: tuple[str, ...],
        limit: int,
    ) -> InventoryPage:
        rows: list[InventoryRow] = []
        cursor = None
        remaining = self._settings.max_page_bytes
        largest = 0

        async for row in result:
            data = encode_record(dict(row))

            if len(data) > self._settings.max_page_bytes:
                raise InventoryLimitExceededException(part=source.table.name)

            largest = max(largest, len(data))

            if len(data) > remaining:
                break

            rows.append(
                InventoryRow(
                    owner=tuple(str(row[key]) for key in source.owner),
                    number=int(row[source.number]),
                    stream=tuple(row[key] for key in source.stream),
                    data=data,
                    stream_created_at=row["created_at"] if source is STREAMS else None,
                )
            )
            remaining -= len(data)
            cursor = tuple(row[key] for key in keys)

        else:
            if len(rows) < limit:
                cursor = None

        return InventoryPage(rows=rows, cursor=cursor, largest_row_bytes=largest)
