from collections.abc import AsyncIterator

from dishka import Provider, Scope, provide
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from src.infra.db.factory import CockroachEngineFactory, CockroachSessionFactory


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
    def session_factory(
        self,
        engine: AsyncEngine,
        factory: CockroachSessionFactory,
    ) -> async_sessionmaker[AsyncSession]:
        return factory.create_sessionmaker(engine)

    @provide(scope=Scope.REQUEST)
    async def session(
        self,
        factory: async_sessionmaker[AsyncSession],
    ) -> AsyncIterator[AsyncSession]:
        async with factory() as session:
            yield session
