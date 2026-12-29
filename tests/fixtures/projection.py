from collections.abc import AsyncIterator

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, insert
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.config_loader import load_config
from src.infra.db.factory import CockroachSessionFactory
from src.infra.db.models.projection import (
    ProjectionCheckpointModel,
    ProjectionSignalLimitModel,
    ProjectionTargetModel,
)
from src.infra.db.session import WriteSession
from src.infra.db.settings import CockroachSettings
from src.infra.projections.control.settings import ProjectionSignalSettings
from src.infra.projections.control.signals import ProjectionSignalLimiter
from src.infra.projections.control.targets import ProjectionTargetCleanup
from src.infra.projections.control.types import MEMBER_HISTORY_GROUP
from tests.ioc.database import engine_provider
from tests.ioc.projection import ProjectionTestProvider


@pytest.fixture
async def projection_request(
    queue_request: AsyncContainer,
) -> AsyncIterator[AsyncContainer]:
    engine = await queue_request.get(AsyncEngine)

    async with (
        create_container(engine_provider(engine), ProjectionTestProvider()) as app,
        app() as request,
    ):
        yield request


@pytest.fixture
async def projection_writes(
    migration_engine: AsyncEngine,
) -> async_sessionmaker[WriteSession]:
    async with migration_engine.begin() as connection:
        for model in (
            ProjectionCheckpointModel,
            ProjectionTargetModel,
            ProjectionSignalLimitModel,
        ):
            await connection.run_sync(model.metadata.tables[model.__tablename__].create)

    factory = CockroachSessionFactory(
        _settings=load_config(CockroachSettings, "cockroach")
    )

    return factory.create_write_sessionmaker(migration_engine)


@pytest.fixture
def projection_cleanup(
    projection_writes: async_sessionmaker[WriteSession],
) -> ProjectionTargetCleanup:
    return ProjectionTargetCleanup(
        _sessions=projection_writes, _retry=TransactionRetry()
    )


@pytest.fixture
async def projection_limiter(
    migration_engine: AsyncEngine,
    projection_writes: async_sessionmaker[WriteSession],
) -> ProjectionSignalLimiter:
    async with projection_writes.begin() as session:
        await session.execute(
            insert(ProjectionSignalLimitModel).values(
                projection_group=MEMBER_HISTORY_GROUP.projection_group,
                next_at=func.now(),
                turn=0,
            )
        )

    factory = CockroachSessionFactory(
        _settings=load_config(CockroachSettings, "cockroach")
    )

    return ProjectionSignalLimiter(
        _writes=projection_writes,
        _reads=factory.create_read_sessionmaker(migration_engine),
        _retry=TransactionRetry(),
        _settings=ProjectionSignalSettings(interval_ms=1000, max_signals=4),
    )
