from dishka import Provider, Scope, from_context
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession


class SessionContextProvider(Provider):
    session = from_context(AsyncSession, scope=Scope.REQUEST, override=True)


def engine_provider(engine: AsyncEngine) -> Provider:
    provider = Provider(scope=Scope.APP)
    provider.provide(lambda: engine, provides=AsyncEngine, override=True)

    return provider
