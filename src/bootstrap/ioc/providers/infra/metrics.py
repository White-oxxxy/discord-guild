from collections.abc import AsyncIterator

from dishka import Provider, Scope, provide

from src.infra.adapters.metrics.factory import MetricsServer, MetricsServerFactory
from src.infra.exception import ConfigError


class MetricsProvider(Provider):
    factory = provide(MetricsServerFactory, scope=Scope.APP)

    @provide(scope=Scope.APP)
    async def server(
        self, factory: MetricsServerFactory
    ) -> AsyncIterator[MetricsServer]:
        server = factory.create()

        if server is None:
            raise ConfigError("Metrics server is disabled")

        try:
            yield server
        finally:
            await server.close()
