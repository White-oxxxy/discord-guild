from dishka import Provider, Scope
from sqlalchemy.ext.asyncio import AsyncEngine


def engine_provider(engine: AsyncEngine) -> Provider:
    provider = Provider(scope=Scope.APP)
    provider.provide(lambda: engine, provides=AsyncEngine, override=True)

    return provider
