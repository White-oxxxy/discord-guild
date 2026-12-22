from collections.abc import AsyncIterator

from dishka import Provider, Scope, provide
from prometheus_client import CollectorRegistry

from src.infra.adapters.metrics.backlog import BacklogMetrics, BacklogReader
from src.infra.adapters.metrics.backlog_collector import BacklogCollector
from src.infra.adapters.metrics.factory import MetricsServer, start_metrics_server
from src.infra.adapters.metrics.inbox_backlog import InboxBacklogReader
from src.infra.adapters.metrics.sampler import BacklogSampler
from src.infra.adapters.metrics.settings import ExporterSettings


class ExporterProvider(Provider):
    metrics = provide(BacklogMetrics, scope=Scope.APP)
    reader = provide(BacklogReader, scope=Scope.APP)
    inbox = provide(InboxBacklogReader, scope=Scope.APP)
    sampler = provide(BacklogSampler, scope=Scope.APP)
    collector = provide(BacklogCollector, scope=Scope.APP)

    @provide(scope=Scope.APP)
    async def server(
        self, settings: ExporterSettings, collector: BacklogCollector
    ) -> AsyncIterator[MetricsServer]:
        registry = CollectorRegistry()
        registry.register(collector)
        server = start_metrics_server(registry, settings.host, settings.port)

        try:
            yield server
        finally:
            await server.close()
