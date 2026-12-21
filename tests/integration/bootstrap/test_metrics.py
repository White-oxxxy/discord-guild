import asyncio
from pathlib import Path
from unittest.mock import patch

import pytest

from src.bootstrap.taskiq.worker import create_worker
from src.infra.adapters.metrics.exception import MetricsServerStartException
from src.infra.adapters.taskiq import broker
from tests.fixtures.metrics import read_metrics


@pytest.fixture
def metrics_config(
    config_path: Path,
    unused_tcp_port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    document = Path("config/config.toml").read_text()
    config_path.write_text(
        document.replace("enabled = false", "enabled = true").replace(
            "port = 9108", f"port = {unused_tcp_port}"
        )
    )
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    monkeypatch.delenv("KAFKA_SASL_USERNAME", raising=False)
    monkeypatch.delenv("KAFKA_SASL_PASSWORD", raising=False)


@pytest.mark.usefixtures("metrics_config")
async def test_worker_closes_metrics_after_consumer_start_failure(
    unused_tcp_port: int,
) -> None:
    async def fail() -> None:
        report = await asyncio.to_thread(read_metrics, unused_tcp_port)
        assert "discord_guild_review_signals_received_total" in report
        raise ConnectionError("Consumer startup failed")

    with patch("src.bootstrap.taskiq.worker.configure_logging"):
        worker = create_worker()

    with (
        patch.object(worker, "_check_topics"),
        patch.object(broker.AIOKafkaConsumer, "start", side_effect=fail),
        pytest.raises(ConnectionError, match="Consumer startup failed"),
    ):
        await worker.startup()

    with pytest.raises(ConnectionRefusedError):
        await asyncio.to_thread(read_metrics, unused_tcp_port)


@pytest.mark.usefixtures("metrics_config")
async def test_port_conflict_preserves_start_error(unused_tcp_port: int) -> None:
    with patch("src.bootstrap.taskiq.worker.configure_logging"):
        worker = create_worker()

    listener = await asyncio.start_server(
        lambda _, writer: writer.close(), "127.0.0.1", unused_tcp_port
    )

    async with listener:
        with (
            patch.object(worker, "_check_topics"),
            patch.object(broker, "AIOKafkaConsumer") as consumer,
            pytest.raises(MetricsServerStartException) as error,
        ):
            await worker.startup()

        assert error.value.port == unused_tcp_port
        consumer.assert_not_called()
