from collections.abc import AsyncIterator

from dishka import Provider, Scope, alias, provide
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from src.infra.db.factory import CockroachEngineFactory, CockroachSessionFactory
from src.infra.db.session import ReadSession, WriteSession


class DatabaseProvider(Provider):
    engine_factory = provide(CockroachEngineFactory, scope=Scope.APP)
    sessions = provide(CockroachSessionFactory, scope=Scope.APP)

    @provide(scope=Scope.APP)
    async def engine(
        self,
        factory: CockroachEngineFactory,
    ) -> AsyncIterator[AsyncEngine]:
        engine = factory.create()

        try:
            yield engine
        finally:
            await engine.dispose()

    @provide(scope=Scope.APP)
    def write_factory(
        self,
        engine: AsyncEngine,
        factory: CockroachSessionFactory,
    ) -> async_sessionmaker[WriteSession]:
        return factory.create_write_sessionmaker(engine)

    @provide(scope=Scope.APP)
    def read_factory(
        self,
        engine: AsyncEngine,
        factory: CockroachSessionFactory,
    ) -> async_sessionmaker[ReadSession]:
        return factory.create_read_sessionmaker(engine)

    @provide(scope=Scope.REQUEST)
    async def write_session(
        self,
        factory: async_sessionmaker[WriteSession],
    ) -> AsyncIterator[WriteSession]:
        async with factory() as session:
            yield session

    @provide(scope=Scope.REQUEST)
    async def read_session(
        self,
        factory: async_sessionmaker[ReadSession],
    ) -> AsyncIterator[ReadSession]:
        async with factory() as session:
            yield session

    session = alias(WriteSession, provides=AsyncSession)
    session_factory = alias(
        async_sessionmaker[WriteSession],
        provides=async_sessionmaker[AsyncSession],
    )
