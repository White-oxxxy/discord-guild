from collections.abc import Iterator
from pathlib import Path
from typing import Literal
from uuid import uuid4

import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from testcontainers.community.kafka import KafkaContainer

from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings


@pytest.fixture(scope="session")
def kafka() -> Iterator[str]:
    with KafkaContainer("confluentinc/cp-kafka:7.8.0").with_kraft() as broker:
        yield broker.get_bootstrap_server()


@pytest.fixture
async def signal_settings(kafka: str) -> TaskiqKafkaSettings:
    group = f"guild-{uuid4()}"
    topics = (f"{group}.reassessment", f"{group}.reevaluation")
    settings = TaskiqKafkaSettings(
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
bootstrap_servers = ["{signal_settings.bootstrap_servers[0]}"]
client_id = "guild-test"
group_id = "{signal_settings.group_id}"
reassessment_topic = "{signal_settings.reassessment_topic}"
reevaluation_topic = "{signal_settings.reevaluation_topic}"
auto_commit_interval_ms = {signal_settings.auto_commit_interval_ms}
auto_offset_reset = "{auto_offset_reset}"
"""
    )
