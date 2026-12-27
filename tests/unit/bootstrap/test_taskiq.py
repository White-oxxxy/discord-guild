from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, patch

import certifi
import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.bootstrap.config import Config, Process, load_process_config
from src.bootstrap.ioc.container import create_container
from src.bootstrap.taskiq.worker import create_worker
from src.infra.adapters.circuit_breaker.breaker import CircuitBreaker
from src.infra.adapters.event_store.processor import (
    MemberReassessmentProcessor,
    MemberReevaluationProcessor,
)
from src.infra.adapters.metrics.factory import MetricsServer, MetricsServerFactory
from src.infra.adapters.metrics.settings import MetricsSettings
from src.infra.adapters.taskiq import broker
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.settings import (
    SchedulerSettings,
    TaskiqKafkaSettings,
    WorkerSettings,
)
from src.infra.db.settings import CockroachSettings
from src.infra.exception import ConfigError


@pytest.fixture(autouse=True)
def clear_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KAFKA_SASL_USERNAME", raising=False)
    monkeypatch.delenv("KAFKA_SASL_PASSWORD", raising=False)


@pytest.mark.parametrize(
    ("path", "server"),
    [
        ("config/config.toml", "127.0.0.1:9092"),
        ("config/docker.toml", "kafka:29092"),
    ],
)
@pytest.mark.parametrize("process", ["scheduler", "worker"])
def test_process_config(process: Process, path: str, server: str) -> None:
    config = load_process_config(process, path)

    assert config.taskiq is not None
    assert config.taskiq.bootstrap_servers == (server,)

    if process == "scheduler":
        assert config.scheduler == SchedulerSettings(interval_seconds=10)
        assert config.cockroach is None
        assert config.worker is None
        assert config.metrics is None

    else:
        assert config.worker == WorkerSettings(
            batch_size=100,
            batch_timeout_seconds=10,
            signal_max_age_seconds=30,
            shutdown_timeout_seconds=30,
        )
        assert config.metrics == MetricsSettings(
            host="127.0.0.1" if path == "config/config.toml" else "0.0.0.0"
        )
        assert config.cockroach is not None
        assert config.scheduler is None


async def test_scheduler_without_database(
    config_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config_path.write_text(f"""
[logging]
[scheduler]
interval_seconds = 15
[taskiq]
security_protocol = "SASL_SSL"
sasl_mechanism = "SCRAM-SHA-512"
ssl_ca_location = "{certifi.where()}"
bootstrap_servers = ["localhost:9092"]
client_id = "scheduler"
group_id = "review"
reassessment_topic = "reassessment"
reevaluation_topic = "reevaluation"
[worker]
batch_size = -1
[metrics]
port = -1
""")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "scheduler")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "private-key")

    async with create_container(process="scheduler") as app:
        config_path.write_text("")
        config = await app.get(Config)
        settings = await app.get(TaskiqKafkaSettings)

        assert settings is config.taskiq
        assert settings.sasl_username == "scheduler"
        assert "private-key" not in repr(config)
        assert await app.get(SchedulerSettings) == SchedulerSettings(
            interval_seconds=15
        )

        with pytest.raises(ConfigError, match="cockroach"):
            await app.get(CockroachSettings)

        with pytest.raises(ConfigError, match="worker"):
            await app.get(WorkerSettings)


async def test_worker_scopes(
    config_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    document = Path("config/config.toml").read_text()
    config_path.write_text(
        document.replace("interval_seconds = 10", "interval_seconds = 0")
    )
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    async with create_container(process="worker") as app:
        config = await app.get(Config)
        factory = await app.get(TaskiqKafkaBrokerFactory)

        assert await app.get(WorkerSettings) is config.worker
        assert await app.get(MetricsSettings) is config.metrics
        breaker = await app.get(CircuitBreaker)
        assert config.worker is not None
        assert breaker.settings is config.worker.circuit_breaker
        assert await app.get(CockroachSettings) is config.cockroach

        with pytest.raises(ConfigError, match="scheduler"):
            await app.get(SchedulerSettings)

        async with app() as request:
            session = await request.get(AsyncSession)
            reassess = await request.get(MemberReassessmentProcessor)
            reevaluate = await request.get(MemberReevaluationProcessor)

        async with app() as request:
            assert await request.get(TaskiqKafkaBrokerFactory) is factory
            assert await request.get(CircuitBreaker) is breaker
            assert await request.get(AsyncSession) is not session
            assert await request.get(MemberReassessmentProcessor) is not reassess
            assert await request.get(MemberReevaluationProcessor) is not reevaluate


@pytest.mark.parametrize(
    ("process", "section", "field"),
    [
        ("scheduler", "scheduler", "interval_seconds"),
        ("worker", "metrics", "port"),
        ("worker", "worker", "batch_size"),
        ("worker", "worker", "batch_timeout_seconds"),
        ("worker", "worker", "signal_max_age_seconds"),
        ("worker", "worker", "shutdown_timeout_seconds"),
    ],
)
def test_invalid_process_settings(
    process: Process, section: str, field: str, config_path: Path
) -> None:
    document = Path("config/config.toml").read_text()
    lines = document.splitlines()
    start = lines.index(f"[{section}]") + 1

    for index in range(start, len(lines)):
        if lines[index].startswith(f"{field} ="):
            lines[index] = f"{field} = 0"
            break

    config_path.write_text("\n".join(lines))

    with pytest.raises(ConfigError, match=f"{section}.{field}"):
        load_process_config(process, config_path)


@pytest.mark.parametrize(
    ("process", "section"),
    [
        ("scheduler", "taskiq"),
        ("scheduler", "scheduler"),
        ("worker", "cockroach"),
        ("worker", "worker"),
        ("worker", "metrics"),
    ],
)
def test_missing_process_section(
    process: Process, section: str, config_path: Path
) -> None:
    document = Path("config/config.toml").read_text()
    config_path.write_text(document.replace(f"[{section}", "[unused"))

    with pytest.raises(ConfigError, match=f"Missing configuration section {section}"):
        load_process_config(process, config_path)


def test_conflicting_config_sources() -> None:
    with pytest.raises(ConfigError, match="config or process"):
        create_container(config=Config(), process="worker")


async def test_worker_metrics_lifetime() -> None:
    config = load_process_config("worker", "config/config.toml")
    config = replace(config, metrics=MetricsSettings(enabled=True))

    with patch.object(MetricsServerFactory, "create", autospec=True) as create:
        server = create.return_value
        server.close = AsyncMock()

        async with create_container(config=config) as app:
            assert await app.get(MetricsServer) is server

            async with app() as request:
                assert await request.get(MetricsServer) is server

            create.assert_called_once()
            server.close.assert_not_awaited()

        server.close.assert_awaited_once()


async def test_worker_skips_disabled_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    with patch("src.bootstrap.taskiq.worker.configure_logging"):
        worker = create_worker()

    with (
        patch.object(worker, "_check_topics"),
        patch.object(broker, "AIOKafkaConsumer", autospec=True) as consumer,
        patch.object(MetricsServerFactory, "create") as create,
    ):
        try:
            await worker.startup()
            create.assert_not_called()
        finally:
            await worker.shutdown()

        consumer.return_value.stop.assert_awaited_once()


@pytest.mark.parametrize("path", ["config/config.toml", "config/docker.toml"])
def test_exporter_config_isolation(path: str) -> None:
    config = load_process_config("exporter", path)

    assert config.exporter is not None
    assert config.exporter.port == 9109
    assert config.cockroach is not None
    assert config.metrics is config.taskiq is config.worker is config.scheduler is None
    assert load_process_config("worker", path).exporter is None
    assert load_process_config("scheduler", path).exporter is None
