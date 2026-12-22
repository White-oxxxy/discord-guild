import asyncio
from collections.abc import Callable
from http.client import HTTPConnection
from threading import Event
from unittest.mock import patch

import pytest
from prometheus_client.parser import text_string_to_metric_families

from src.infra.adapters.circuit_breaker.breaker import CircuitBreaker
from src.infra.adapters.circuit_breaker.settings import CircuitBreakerSettings
from src.infra.adapters.event_store.metrics import ReviewMetrics
from src.infra.adapters.metrics.collector import ReviewMetricsCollector, ReviewSnapshot
from src.infra.adapters.metrics.exception import MetricsServerStartException
from src.infra.adapters.metrics.factory import MetricsServerFactory
from src.infra.adapters.metrics.settings import MetricsSettings
from src.infra.db.availability import is_database_unavailable


def make_factory(port: int, metrics: ReviewMetrics) -> MetricsServerFactory:
    return MetricsServerFactory(
        _settings=MetricsSettings(enabled=True, port=port),
        _metrics=metrics,
        _breaker=CircuitBreaker(
            settings=CircuitBreakerSettings(), is_unavailable=is_database_unavailable
        ),
    )


def scrape(port: int) -> tuple[float, float]:
    client = HTTPConnection("127.0.0.1", port, timeout=5)

    try:
        client.request("GET", "/metrics")
        response = client.getresponse()
        assert response.status == 200
        families = list(text_string_to_metric_families(response.read().decode()))
    finally:
        client.close()

    assert len(families) == 12
    values = {
        sample.name: sample.value
        for family in families
        for sample in family.samples
        if sample.labels == {"queue": "reassessment"}
    }

    return (
        values["discord_guild_review_processing_failures_total"],
        values["discord_guild_review_resolution_failures_total"],
    )


async def test_concurrent_scrapes_during_updates(unused_tcp_port: int) -> None:
    metrics = ReviewMetrics()
    queue = metrics.queues["reassessment"]

    async def update() -> None:
        while True:
            queue.processing_failures += 1
            queue.resolution_failures += 1
            await asyncio.sleep(0.001)

    server = make_factory(unused_tcp_port, metrics).create()
    assert server is not None

    try:
        task = asyncio.create_task(update())

        try:
            results = await asyncio.gather(
                *(asyncio.to_thread(scrape, unused_tcp_port) for _ in range(4))
            )
            assert all(first == second > 0 for first, second in results)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    finally:
        await server.close()


async def test_port_conflict_and_release_after_error(unused_tcp_port: int) -> None:
    factory = make_factory(unused_tcp_port, ReviewMetrics())

    first = factory.create()
    assert first is not None

    try:
        with pytest.raises(MetricsServerStartException) as error:
            factory.create()

        assert error.value.port == unused_tcp_port
        assert isinstance(error.value.__cause__, OSError)
    finally:
        await first.close()

    second = factory.create()
    assert second is not None

    try:
        assert await asyncio.to_thread(scrape, unused_tcp_port) == (0, 0)
    finally:
        await second.close()


async def test_shutdown_during_scrape(unused_tcp_port: int) -> None:
    loop = asyncio.get_running_loop()
    reading = asyncio.Event()
    release = Event()
    read = ReviewMetricsCollector._read

    def wait_for_shutdown(
        collector: ReviewMetricsCollector, snapshot: Callable[[], ReviewSnapshot]
    ) -> ReviewSnapshot:
        loop.call_soon_threadsafe(reading.set)
        assert release.wait(timeout=5)
        return read(collector, snapshot)

    with patch.object(ReviewMetricsCollector, "_read", wait_for_shutdown):
        server = make_factory(unused_tcp_port, ReviewMetrics()).create()
        assert server is not None
        request = asyncio.create_task(asyncio.to_thread(scrape, unused_tcp_port))

        try:
            await asyncio.wait_for(reading.wait(), timeout=3)
        finally:
            loop.call_soon(release.set)
            await server.close()

        assert await request == (0, 0)
