import asyncio
from dataclasses import dataclass
from threading import Thread
from wsgiref.simple_server import WSGIServer

from prometheus_client import CollectorRegistry, start_http_server

from src.infra.adapters.circuit_breaker.breaker import CircuitBreaker
from src.infra.adapters.event_store.metrics import ReviewMetrics
from src.infra.adapters.metrics.collector import ReviewMetricsCollector
from src.infra.adapters.metrics.exception import MetricsServerStartException
from src.infra.adapters.metrics.settings import MetricsSettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MetricsServer:
    _server: WSGIServer
    _thread: Thread

    async def close(self) -> None:
        await asyncio.to_thread(self._stop)

    def _stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MetricsServerFactory:
    _settings: MetricsSettings
    _metrics: ReviewMetrics
    _breaker: CircuitBreaker

    def create(self) -> MetricsServer | None:
        settings = self._settings

        if not settings.enabled:
            return None

        registry = CollectorRegistry()
        registry.register(
            ReviewMetricsCollector(
                _metrics=self._metrics,
                _breaker=self._breaker,
                _loop=asyncio.get_running_loop(),
                _timeout=settings.snapshot_timeout_seconds,
            )
        )

        return start_metrics_server(registry, settings.host, settings.port)


def start_metrics_server(
    registry: CollectorRegistry, host: str, port: int
) -> MetricsServer:
    try:
        server, thread = start_http_server(port=port, addr=host, registry=registry)
    except OSError as error:
        raise MetricsServerStartException(host=host, port=port) from error

    return MetricsServer(_server=server, _thread=thread)
