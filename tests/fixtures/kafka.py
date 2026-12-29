from collections.abc import Iterator
from pathlib import Path
from typing import Literal
from uuid import uuid4

import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from testcontainers.community.kafka import KafkaContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy

from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings


@pytest.fixture(scope="session")
def kafka_network() -> Iterator[Network]:
    with Network() as network:
        yield network


@pytest.fixture(scope="session")
def kafka(kafka_network: Network) -> Iterator[str]:
    broker = (
        KafkaContainer("confluentinc/cp-kafka:7.8.0")
        .with_kraft()
        .with_network(kafka_network)
        .with_network_aliases("kafka")
    )

    with broker:
        yield broker.get_bootstrap_server()


@pytest.fixture(scope="session")
def schema_registry(kafka: str, kafka_network: Network) -> Iterator[str]:
    registry = (
        DockerContainer("confluentinc/cp-schema-registry:7.8.0")
        .with_network(kafka_network)
        .with_env("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
        .with_env(
            "SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:9092"
        )
        .with_env("SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR", "1")
        .with_exposed_ports(8081)
        .waiting_for(HttpWaitStrategy(8081, "/subjects"))
    )

    with registry:
        host = registry.get_container_host_ip()
        yield f"http://{host}:{registry.get_exposed_port(8081)}"


@pytest.fixture
def clear_kafka_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KAFKA_SASL_USERNAME", raising=False)
    monkeypatch.delenv("KAFKA_SASL_PASSWORD", raising=False)
    monkeypatch.delenv("SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", raising=False)


@pytest.fixture
async def signal_settings(kafka: str) -> TaskiqKafkaSettings:
    group = f"guild-{uuid4()}"
    topics = (f"{group}.reassessment", f"{group}.reevaluation")
    settings = TaskiqKafkaSettings(
        security_protocol="PLAINTEXT",
        bootstrap_servers=(kafka,),
        client_id="guild-test",
        group_id=group,
        reassessment_topic=topics[0],
        reevaluation_topic=topics[1],
        auto_commit_interval_ms=250,
    )
    admin = AIOKafkaAdminClient(bootstrap_servers=kafka)

    try:
        await admin.start()
        await admin.create_topics([NewTopic(name, 1, 1) for name in topics])
    finally:
        await admin.close()

    return settings


def configure_processes(
    config_path: Path,
    signal_settings: TaskiqKafkaSettings,
    monkeypatch: pytest.MonkeyPatch,
    shutdown_timeout: int,
    *,
    metrics_port: int | None = None,
    interval_seconds: int = 1,
    batch_size: int = 100,
    auto_offset_reset: Literal["earliest", "latest"] = "earliest",
) -> None:
    monkeypatch.delenv("KAFKA_SASL_USERNAME", raising=False)
    monkeypatch.delenv("KAFKA_SASL_PASSWORD", raising=False)
    config_path.write_text(
        config_path.read_text()
        + f"""
[logging]
[outbox.write]
enabled = false
max_rows = 128
max_payload_bytes = 1048576

[inbox]
candidate_batch_size = 16
candidate_ttl_ms = 1000
max_candidate_rounds = 2
max_consecutive_claims = 8
max_candidate_batches = 8
idle_interval_ms = 50
error_interval_ms = 200
shutdown_timeout_seconds = {shutdown_timeout}
[scheduler]
interval_seconds = {interval_seconds}
[worker]
batch_size = {batch_size}
batch_timeout_seconds = 10
signal_max_age_seconds = 30
shutdown_timeout_seconds = {shutdown_timeout}
[metrics]
enabled = {"true" if metrics_port is not None else "false"}
port = {metrics_port or 9108}
[taskiq]
security_protocol = "PLAINTEXT"
bootstrap_servers = ["{signal_settings.bootstrap_servers[0]}"]
client_id = "guild-test"
group_id = "{signal_settings.group_id}"
reassessment_topic = "{signal_settings.reassessment_topic}"
reevaluation_topic = "{signal_settings.reevaluation_topic}"
auto_commit_interval_ms = {signal_settings.auto_commit_interval_ms}
auto_offset_reset = "{auto_offset_reset}"
"""
    )
