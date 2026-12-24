from dataclasses import dataclass
from typing import Literal

from sqlalchemy import Select, select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from src.infra.adapters.inbox_outbox.adapters.candidate_reader import _heads
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.candidate_reader import CANDIDATE_BATCH_SIZE
from src.infra.db.models.base import BaseModel

type Layout = Literal["single", "split"]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineLayout:
    name: Layout

    def change(self, *, resolve: bool) -> str:
        table = f"quarantine_{self.name}"
        if resolve:
            statement = (
                f"UPDATE {table} SET resolved_at = now() "
                "WHERE id = :id AND resolved_at IS NULL"
            )
        else:
            statement = (
                f"INSERT INTO {table} (id, guild_id, position, payload) "
                "VALUES (:id, :guild, :position, :payload) ON CONFLICT DO NOTHING"
            )

        if self.name == "single":
            return statement + " RETURNING id"

        change = (
            "DELETE FROM barriers USING changed WHERE "
            "barriers.guild_id = changed.guild_id AND "
            "barriers.position = changed.position AND barriers.id = changed.id"
            if resolve
            else "INSERT INTO barriers SELECT guild_id, position, id FROM changed"
        )
        return f"WITH changed AS ({statement} RETURNING guild_id, position, id) {change} RETURNING barriers.id"

    def eligible(self) -> str:
        source = "quarantine_single" if self.name == "single" else "barriers"
        active = "b.resolved_at IS NULL AND " if self.name == "single" else ""
        return (
            f"NOT EXISTS (SELECT 1 FROM {source} AS b WHERE {active}"
            "b.guild_id = inbox_deliveries.queue_key "
            "AND b.position <= inbox_deliveries.stream_position)"
        )

    def head(self, *, baseline: bool = False) -> str:
        condition = "" if baseline else f" AND {self.eligible()}"

        return (
            "SELECT stream_position FROM inbox_deliveries "
            "WHERE subscription = :subscription AND source_context = 'Collector' "
            "AND aggregate_type = 'DiscordObservation' AND queue_key = :guild "
            f"AND status IN ('PENDING','PROCESSING'){condition}"
            " ORDER BY event_created_at, id LIMIT 1"
        )

    def batch(
        self,
        connection: AsyncConnection,
        subscription: InboxSubscription,
        *,
        baseline: bool = False,
    ) -> str:
        statement = _heads(subscription, ()).element
        assert isinstance(statement, Select)
        if not baseline:
            statement = statement.where(text(self.eligible()))

        heads = statement.subquery()
        batch = (
            select(heads.c.source_context, heads.c.aggregate_type, heads.c.queue_key)
            .order_by(heads.c.event_created_at, heads.c.id)
            .limit(CANDIDATE_BATCH_SIZE)
        )
        return str(
            batch.compile(
                dialect=connection.dialect, compile_kwargs={"literal_binds": True}
            )
        )


LAYOUTS = (QuarantineLayout(name="single"), QuarantineLayout(name="split"))


async def prepare_quarantine(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(BaseModel.metadata.create_all)

    async with engine.begin() as conn:
        await conn.exec_driver_sql(
            "ALTER TABLE inbox_deliveries ADD COLUMN stream_position DECIMAL(20,0)"
        )

    async with engine.begin() as conn:
        for index in ("ix_inbox_partition_head", "ix_inbox_partition_queue"):
            await conn.exec_driver_sql(f"DROP INDEX inbox_deliveries@{index}")

    async with engine.begin() as conn:
        for name, columns in (
            (
                "heads",
                "source_context, aggregate_type, queue_key, event_created_at, id",
            ),
            (
                "queue",
                "event_created_at, id, source_context, aggregate_type, queue_key",
            ),
        ):
            await conn.exec_driver_sql(
                f"CREATE INDEX {name} ON inbox_deliveries (subscription, {columns}) "
                "STORING (stream_position) WHERE status IN ('PENDING','PROCESSING')"
            )

        for layout in LAYOUTS:
            await conn.exec_driver_sql(
                f"CREATE TABLE quarantine_{layout.name} (id UUID PRIMARY KEY, "
                "guild_id STRING NOT NULL, position DECIMAL(20,0) NOT NULL, "
                "payload BYTES NOT NULL, resolved_at TIMESTAMPTZ)"
            )
        await conn.exec_driver_sql(
            "CREATE INDEX active_rejections ON quarantine_single (guild_id, position) "
            "WHERE resolved_at IS NULL"
        )
        await conn.exec_driver_sql(
            "CREATE TABLE barriers (guild_id STRING, position DECIMAL(20,0), "
            "id UUID REFERENCES quarantine_split(id), PRIMARY KEY (guild_id, position, id))"
        )

    async with engine.begin() as conn:
        await conn.exec_driver_sql(
            "INSERT INTO inbox_messages (event_id,event_type,event_version,aggregate_id,"
            "aggregate_type,payload,source_context,event_created_at) "
            "SELECT gen_random_uuid(),'guild.member.observed',1,i::STRING,"
            "'DiscordObservation','{}','Collector',now() + i * INTERVAL '1 second' "
            "FROM generate_series(1,2048) AS t(i)"
        )
        await conn.exec_driver_sql(
            "INSERT INTO inbox_deliveries (id,subscription,event_id,source_context,aggregate_type,"
            "queue_key,event_created_at,status,stream_position) "
            "SELECT gen_random_uuid(),s,event_id,source_context,aggregate_type,"
            "(((aggregate_id::INT-1) // 4)+1)::STRING,event_created_at,'PENDING',"
            "((aggregate_id::INT-1) % 4)+101 FROM inbox_messages "
            "CROSS JOIN (VALUES ('command'), ('evidence')) AS v(s)"
        )
        for layout in LAYOUTS:
            await conn.exec_driver_sql(
                f"INSERT INTO quarantine_{layout.name} "
                "SELECT gen_random_uuid(), i::STRING, 10, repeat('x',4096)::BYTES, now() "
                "FROM generate_series(1,2048) AS t(i)"
            )
