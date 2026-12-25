from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.ioc.container import create_container
from src.infra.db.models.base import BaseModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from tests.ioc.database import engine_provider


@pytest.fixture
async def checkpoint_app(
    migration_engine: AsyncEngine,
) -> AsyncIterator[AsyncContainer]:
    async with checkpoint_container(migration_engine) as app:
        yield app


@asynccontextmanager
async def checkpoint_container(
    migration_engine: AsyncEngine,
) -> AsyncIterator[AsyncContainer]:
    async with migration_engine.begin() as connection:
        await connection.run_sync(
            BaseModel.metadata.create_all,
            tables=[
                BaseModel.metadata.tables[model.__tablename__]
                for model in (
                    InboxMessageModel,
                    InboxDeliveryModel,
                    KafkaQuarantineModel,
                    InboxProcessingBarrierModel,
                )
            ],
        )
        await connection.exec_driver_sql("""
            CREATE TABLE checkpoint_probe (
                partition_id INT PRIMARY KEY,
                next_offset INT8 NOT NULL,
                ownership_epoch INT8 NOT NULL
            )
        """)
        await connection.exec_driver_sql(
            "INSERT INTO checkpoint_probe VALUES (0, 100, 0)"
        )

    async with create_container(engine_provider(migration_engine)) as app:
        yield app
