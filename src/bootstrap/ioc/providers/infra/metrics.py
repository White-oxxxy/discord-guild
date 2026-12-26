import asyncio
from collections.abc import AsyncIterator

from dishka import Provider, Scope, provide
from prometheus_client import CollectorRegistry

from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.processors.resilient import InboxCircuitBreaker
from src.infra.adapters.metrics.collector import CircuitMetricsCollector
from src.infra.adapters.metrics.factory import (
    MetricsServer,
    MetricsServerFactory,
    start_metrics_server,
)
from src.infra.adapters.metrics.inbox import InboxMetrics, create_inbox_metrics
from src.infra.adapters.metrics.settings import MetricsSettings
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

    @provide(scope=Scope.APP)
    async def inbox_metrics(
        self, settings: InboxSettings, breaker: InboxCircuitBreaker
    ) -> AsyncIterator[dict[InboxSubscription, InboxMetrics]]:
        if not settings.metrics_enabled:
            yield {}
            return

        registry = CollectorRegistry()
        registry.register(
            CircuitMetricsCollector(
                _breaker=breaker,
                _loop=asyncio.get_running_loop(),
                _timeout=MetricsSettings().snapshot_timeout_seconds,
            )
        )
        metrics = create_inbox_metrics(registry)
        server = start_metrics_server(
            registry, settings.metrics_host, settings.metrics_port
        )

        try:
            yield metrics
        finally:
            await server.close()
