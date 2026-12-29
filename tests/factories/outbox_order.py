import json
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from functools import lru_cache
from typing import Self
from uuid import UUID

from sqlalchemy import (
    MetaData,
    Table,
    bindparam,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from sqlalchemy.sql.elements import TextClause

from src.infra.adapters.inbox_outbox.adapters.pending import next_pending
from src.infra.adapters.inbox_outbox.message import MessageStatus, OutboxMessage
from src.infra.db.models.outbox import OutboxCounterModel, OutboxMessageModel

MAX_ROWS = 128
MAX_PAYLOAD_BYTES = 1_048_576
MAX_PARAMETERS = 32_767


class OutboxPayloadTooLarge(Exception):
    pass


def chunks(batch: list[OutboxMessage]) -> Iterator[list[OutboxMessage]]:
    start = 0
    size = 0

    for index, message in enumerate(batch):
        length = len(json.dumps(message.payload).encode())

        if length > MAX_PAYLOAD_BYTES:
            raise OutboxPayloadTooLarge

        if index - start == MAX_ROWS or size + length > MAX_PAYLOAD_BYTES:
            yield batch[start:index]
            start = index
            size = 0

        size += length

    if start < len(batch):
        yield batch[start:]


class WriteMode(StrEnum):
    CURRENT = "current"
    PLAIN = "plain"
    COUNTER = "counter"
    UNIQUE = "unique"
    POSITIONS = "positions"
    PREPARED = "prepared"
    COMBINED = "combined"


@lru_cache(maxsize=8)
def batch_statement(fields: tuple[str, ...], count: int, mode: WriteMode) -> TextClause:
    if count * len(fields) + 2 > MAX_PARAMETERS:
        raise OutboxPayloadTooLarge

    columns = OutboxMessageModel.metadata.tables["outbox"].c
    bindings = []
    records = []

    for index in range(count):
        params = []

        for name in fields:
            param = f"{name}_{index}"
            bindings.append(bindparam(param, type_=columns[name].type))
            params.append(f":{param}")

        records.append(f"({index}, {', '.join(params)})")

    names = ", ".join(fields)
    prefix = ""
    source = ""
    start = ":first"

    if mode == WriteMode.PLAIN:
        return text(f"""
            INSERT INTO outbox ({names})
            SELECT {names}
            FROM (VALUES {", ".join(records)}) AS batch (ordinal, {names})
        """).bindparams(*bindings)

    if mode == WriteMode.COMBINED:
        prefix = """
            WITH allocated AS (
                INSERT INTO outbox_counters (ordering_key, last_position)
                VALUES (:key, :count)
                ON CONFLICT (ordering_key) DO UPDATE
                SET last_position = outbox_counters.last_position + excluded.last_position
                RETURNING last_position
            )
        """
        source = "CROSS JOIN allocated"
        start = "allocated.last_position - :count + 1"

    return text(f"""
        {prefix}
        INSERT INTO outbox ({names}, ordering_key, ordering_position)
        SELECT {names}, :key, {start} + ordinal
        FROM (VALUES {", ".join(records)}) AS batch (ordinal, {names})
        {source}
    """).bindparams(*bindings)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class OutboxExperiment:
    messages: Table
    counters: Table | None
    mode: WriteMode

    @classmethod
    async def create(cls, engine: AsyncEngine, *, mode: WriteMode) -> Self:
        metadata = MetaData()
        messages = OutboxMessageModel.metadata.tables["outbox"].to_metadata(metadata)
        counters = None

        if mode not in (WriteMode.CURRENT, WriteMode.PLAIN):
            counters = OutboxCounterModel.metadata.tables[
                "outbox_counters"
            ].to_metadata(metadata)

        if mode in (WriteMode.CURRENT, WriteMode.PLAIN, WriteMode.COUNTER):
            messages.constraints = {
                constraint
                for constraint in messages.constraints
                if constraint.name != "uq_outbox_ordering"
            }

        if mode not in (WriteMode.POSITIONS, WriteMode.PREPARED, WriteMode.COMBINED):
            messages.indexes = {
                index
                for index in messages.indexes
                if index.name != "ix_outbox_active_positions"
            }

        async with engine.begin() as connection:
            await connection.run_sync(metadata.create_all)

        return cls(messages=messages, counters=counters, mode=mode)

    async def append_many(
        self, session: AsyncSession, groups: dict[str, list[OutboxMessage]]
    ) -> None:
        assert self.mode == WriteMode.COMBINED

        for key in sorted(groups):
            for batch in chunks(groups[key]):
                await self.append(session, key, batch)

    async def append(
        self, session: AsyncSession, key: str, batch: list[OutboxMessage]
    ) -> None:
        assert batch
        rows: list[dict[str, object]] = [
            dict(
                id=item.id,
                event_id=item.event_id,
                event_type=item.event_type,
                event_version=item.event_version,
                source_context=item.source_context,
                aggregate_id=item.aggregate_id,
                aggregate_type=item.aggregate_type,
                aggregate_version=item.aggregate_version,
                payload=item.payload,
                event_created_at=item.created_at,
                status=item.status,
            )
            for item in batch
        ]

        if self.mode in (WriteMode.PLAIN, WriteMode.COMBINED):
            await self._prepared(session, key, rows, first=None)
            return

        if self.counters is not None:
            counters = self.counters
            statement = insert(counters).values(
                ordering_key=key, last_position=len(batch)
            )
            last = await session.scalar(
                statement.on_conflict_do_update(
                    index_elements=[counters.c.ordering_key],
                    set_={"last_position": counters.c.last_position + len(batch)},
                ).returning(counters.c.last_position)
            )
            assert isinstance(last, int)

            first = last - len(batch) + 1

            if self.mode == WriteMode.PREPARED:
                await self._prepared(session, key, rows, first=first)
                return

            for position, row in enumerate(rows, start=first):
                row.update(ordering_key=key, ordering_position=position)

        await session.execute(self.messages.insert().values(rows))

    async def _prepared(
        self,
        session: AsyncSession,
        key: str,
        rows: list[dict[str, object]],
        *,
        first: int | None,
    ) -> None:
        statement = batch_statement(tuple(rows[0]), len(rows), self.mode)
        params = {
            f"{name}_{index}": value
            for index, row in enumerate(rows)
            for name, value in row.items()
        }
        if self.mode != WriteMode.PLAIN:
            params["key"] = key

            if first is None:
                params["count"] = len(rows)
            else:
                params["first"] = first

        await session.execute(statement, params)

    async def claim(
        self, session: AsyncSession, *, grouped: bool = False
    ) -> UUID | None:
        if self.counters is None:
            row = await next_pending(session, OutboxMessageModel)
            return row.event_id if row else None

        assert self.mode not in (WriteMode.COUNTER, WriteMode.UNIQUE)

        if grouped:
            hints = await self.probe(session)
            return await self.claim_available(session, hints)

        async for page in self._pages(session):
            found = await self.claim_available(session, page)
            if found is not None:
                return found

        return None

    async def probe(self, session: AsyncSession) -> list[UUID]:
        async with session.begin():
            async for page in self._pages(session):
                ready = await session.scalars(
                    select(OutboxMessageModel.id)
                    .where(
                        OutboxMessageModel.id.in_(page),
                        OutboxMessageModel.status == MessageStatus.PENDING,
                    )
                    .with_for_update(skip_locked=True)
                )
                available = set(ready)

                if available:
                    return [identity for identity in page if identity in available]

        return []

    async def claim_available(
        self, session: AsyncSession, hints: list[UUID]
    ) -> UUID | None:
        for identity in hints:
            found = await self._lock(session, identity)
            if found is not None:
                return found

        return None

    @staticmethod
    async def _lock(session: AsyncSession, identity: UUID) -> UUID | None:
        row = await session.scalar(
            select(OutboxMessageModel)
            .where(
                OutboxMessageModel.id == identity,
                OutboxMessageModel.status == MessageStatus.PENDING,
            )
            .with_for_update(skip_locked=True)
        )

        return row.event_id if row is not None else None

    @staticmethod
    async def _pages(session: AsyncSession) -> AsyncIterator[list[UUID]]:
        statement = text("""
            SELECT id, event_created_at
            FROM (
                SELECT DISTINCT ON (ordering_key) id, event_created_at
                FROM outbox@ix_outbox_active_positions
                WHERE status != 'PUBLISHED'
                ORDER BY ordering_key, ordering_position
            ) AS heads
            WHERE (event_created_at, id) > (:created, :identity)
            ORDER BY event_created_at, id
            LIMIT 16
        """)
        created = datetime.min.replace(tzinfo=UTC)
        identity = UUID(int=0)

        while True:
            candidates = (
                await session.execute(
                    statement, {"created": created, "identity": identity}
                )
            ).all()

            if candidates:
                yield [item.id for item in candidates]

            if len(candidates) < 16:
                return

            created = candidates[-1].event_created_at
            identity = candidates[-1].id
