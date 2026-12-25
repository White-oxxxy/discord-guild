from sqlalchemy import Select, text
from sqlalchemy.ext.asyncio import AsyncEngine


async def prepare_queue(engine: AsyncEngine, guilds: int, *, depth: int = 4) -> None:
    async with engine.begin() as conn:
        await conn.exec_driver_sql(
            "ALTER TABLE inbox_deliveries ADD COLUMN stream_position DECIMAL(20,0)"
        )

    async with engine.begin() as conn:
        await conn.exec_driver_sql(
            "DROP INDEX inbox_deliveries@ix_inbox_partition_head"
        )
    async with engine.begin() as conn:
        await conn.exec_driver_sql("""
            CREATE INDEX barrier_heads ON inbox_deliveries
                (subscription, source_context, aggregate_type, queue_key, event_created_at, id)
            STORING (event_id, stream_position)
            WHERE status IN ('PENDING','PROCESSING')
        """)

    await seed_queue(engine, guilds, depth=depth)


async def seed_queue(engine: AsyncEngine, guilds: int, *, depth: int) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            text("""
            INSERT INTO inbox_messages
                (event_id,event_type,event_version,aggregate_id,aggregate_type,payload,
                 source_context,event_created_at)
            SELECT gen_random_uuid(),'guild.member.observed',1,i::STRING,'DiscordObservation',
                   jsonb_build_object('stream_position',101 + (i-1)%:depth,'body',repeat('x',512)),
                   'Collector',now() + i * INTERVAL '1 second'
            FROM generate_series(1, :size) AS t(i)
        """),
            {"size": guilds * depth, "depth": depth},
        )
        await conn.execute(
            text("""
            INSERT INTO inbox_deliveries
                (id,subscription,event_id,source_context,aggregate_type,
                 queue_key,event_created_at,status,stream_position)
            SELECT gen_random_uuid(),s,event_id,source_context,aggregate_type,
                   (((aggregate_id::INT-1) // :depth)+1)::STRING,event_created_at,'PENDING',
                   ((aggregate_id::INT-1) % :depth)+101
            FROM inbox_messages
            CROSS JOIN (VALUES ('command'), ('evidence')) AS v(s)
        """),
            {"depth": depth},
        )


async def add_barriers(engine: AsyncEngine, first: int, last: int) -> None:
    async with engine.begin() as conn:
        await conn.execute(
            text("""
            WITH added AS (
                INSERT INTO kafka_quarantine
                    (id,cluster_id,topic_id,topic,consumer_group,"partition","offset",
                     headers,payload,error_code,status)
                SELECT gen_random_uuid(),'cluster','generation','directory','guild',0,i,
                       ''::BYTES,repeat('x',4096)::BYTES,'conflict','manual'
                FROM generate_series(:first, :last) AS t(i)
                RETURNING id, "offset"
            )
            INSERT INTO inbox_processing_barriers
                (id,quarantine_id,scope,scope_key,first_blocked_position)
            SELECT gen_random_uuid(),id,'guild',"offset"::STRING,101 FROM added
        """),
            {"first": first, "last": last},
        )


async def plan_tables(engine: AsyncEngine, statement: Select) -> list[str]:
    async with engine.connect() as conn:
        rendered = statement.compile(
            dialect=conn.dialect,
            compile_kwargs={"literal_binds": True},
        )
        result = await conn.exec_driver_sql(f"EXPLAIN {rendered}")
        return sorted(
            {
                line.split("table: ")[1].strip()
                for line in result.scalars()
                if "table: " in line
            }
        )
