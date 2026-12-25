from enum import StrEnum

from sqlalchemy import Column, MetaData, Numeric, Table
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.base import BaseModel
from src.infra.db.models.inbox import InboxDeliveryModel


class Layout(StrEnum):
    JSON = "json"
    COLUMN = "column"
    HEAD = "head"
    QUEUE = "queue"


async def prepare_layout(engine: AsyncEngine, layout: Layout) -> Table | None:
    if layout is Layout.JSON:
        return None

    async with engine.begin() as conn:
        await conn.exec_driver_sql("""
            ALTER TABLE inbox_deliveries ADD COLUMN stream_position DECIMAL(20,0)
            CHECK (stream_position BETWEEN 1 AND 18446744073709551615)
        """)

    if layout in (Layout.HEAD, Layout.QUEUE):
        name = f"ix_inbox_partition_{layout}"
        keys = (
            "subscription, source_context, aggregate_type, queue_key, event_created_at, id"
            if layout is Layout.HEAD
            else "subscription, event_created_at, id, source_context, aggregate_type, queue_key"
        )
        async with engine.begin() as conn:
            await conn.exec_driver_sql(f"DROP INDEX inbox_deliveries@{name}")

        async with engine.begin() as conn:
            await conn.exec_driver_sql(f"""
                CREATE INDEX {name} ON inbox_deliveries ({keys})
                STORING (event_id, stream_position)
                WHERE status IN ('PENDING','PROCESSING')
            """)

    original = BaseModel.metadata.tables[InboxDeliveryModel.__tablename__]
    table = original.to_metadata(MetaData())
    table.append_column(Column("stream_position", Numeric(20, 0)))
    return table
