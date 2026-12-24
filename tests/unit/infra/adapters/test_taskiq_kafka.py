import asyncio
from builtins import anext
from pathlib import Path
from unittest.mock import patch

import certifi
import pytest
from taskiq import BrokerMessage

from src.infra.adapters.taskiq import broker
from src.infra.adapters.taskiq.exception import (
    BrokerClientUnavailableException,
    InvalidSignalTopicException,
    MissingKafkaTopicsException,
)
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.config_loader import load_config
from src.infra.exception import ConfigError


@pytest.mark.parametrize("filename", ["config.toml", "docker.toml"])
@pytest.mark.parametrize("worker", [False, True])
async def test_taskiq_kafka_clients(
    filename: str, worker: bool, monkeypatch: pytest.MonkeyPatch, config_path: Path
) -> None:
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "guild")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "test-password")
    template = (Path("config") / filename).read_text()
    config_path.write_text(
        template.replace(
            'security_protocol = "PLAINTEXT"',
            f'security_protocol = "SASL_SSL"\nsasl_mechanism = "SCRAM-SHA-512"\nssl_ca_location = "{certifi.where()}"',
        )
    )
    settings = load_config(TaskiqKafkaSettings, "taskiq", config_path)

    assert "test-password" not in repr(settings)

    with (
        patch.object(broker, "AIOKafkaAdminClient", autospec=True) as admin,
        patch.object(broker, "AIOKafkaProducer", autospec=True) as producer,
        patch.object(broker, "AIOKafkaConsumer", autospec=True) as consumer,
    ):
        topics = (settings.reassessment_topic, settings.reevaluation_topic)
        admin.return_value.list_topics.return_value = topics
        adapter = TaskiqKafkaBrokerFactory(_settings=settings).create()
        adapter.is_worker_process = worker
        admin.assert_not_called()
        producer.assert_not_called()
        consumer.assert_not_called()

        await adapter.startup()
        await adapter.startup()
        admin.return_value.close.assert_awaited_once()
        admin.return_value.list_topics.assert_awaited_once()

        message = BrokerMessage(
            task_id="1", task_name="review", message=b"signal", labels={}
        )

        if worker:
            producer.assert_not_called()
            assert consumer.call_args.args == topics
            assert consumer.call_args.kwargs["group_id"] == settings.group_id
            assert consumer.call_args.kwargs["enable_auto_commit"] is True

            with pytest.raises(BrokerClientUnavailableException):
                await adapter.kick(message)

        else:
            consumer.assert_not_called()
            assert producer.call_args.kwargs["enable_idempotence"] is True

            with pytest.raises(BrokerClientUnavailableException):
                await anext(adapter.listen())

            for labels in ({}, {"kafka_topic": "other"}):
                message.labels = labels
                with pytest.raises(InvalidSignalTopicException):
                    await adapter.kick(message)

            producer.return_value.send_and_wait.assert_not_awaited()

        await adapter.shutdown()
        await adapter.shutdown()

    client = consumer if worker else producer
    client.return_value.start.assert_awaited_once()
    client.return_value.stop.assert_awaited_once()

    for options in (admin.call_args.kwargs, client.call_args.kwargs):
        assert options["client_id"] == settings.client_id
        assert options["security_protocol"] == "SASL_SSL"
        assert options["sasl_mechanism"] == "SCRAM-SHA-512"
        assert options["ssl_context"].check_hostname
        assert options["sasl_plain_username"] == "guild"
        assert options["sasl_plain_password"] == "test-password"


async def test_missing_topic_closes_admin() -> None:
    settings = load_config(TaskiqKafkaSettings, "taskiq", "config/config.toml")

    with patch.object(broker, "AIOKafkaAdminClient", autospec=True) as admin:
        admin.return_value.list_topics.return_value = [settings.reassessment_topic]
        adapter = TaskiqKafkaBrokerFactory(_settings=settings).create()

        with pytest.raises(MissingKafkaTopicsException) as error:
            await adapter.startup()

        assert error.value.topics == (settings.reevaluation_topic,)
        admin.return_value.close.assert_awaited_once()
        admin.return_value.create_topics.assert_not_called()


@pytest.mark.parametrize(
    "client", ["AIOKafkaAdminClient", "AIOKafkaProducer", "AIOKafkaConsumer"]
)
@pytest.mark.parametrize("error", [RuntimeError, asyncio.CancelledError])
async def test_failed_start_releases_clients(
    client: str, error: type[BaseException]
) -> None:
    settings = load_config(TaskiqKafkaSettings, "taskiq", "config/config.toml")

    with (
        patch.object(broker, "AIOKafkaAdminClient", autospec=True) as admin,
        patch.object(broker, "AIOKafkaProducer", autospec=True) as producer,
        patch.object(broker, "AIOKafkaConsumer", autospec=True) as consumer,
    ):
        admin.return_value.list_topics.return_value = [
            settings.reassessment_topic,
            settings.reevaluation_topic,
        ]
        adapter = TaskiqKafkaBrokerFactory(_settings=settings).create()
        adapter.is_worker_process = client == "AIOKafkaConsumer"
        target = getattr(broker, client).return_value
        target.start.side_effect = error

        with pytest.raises(error):
            await adapter.startup()

        await adapter.shutdown()
        admin.return_value.close.assert_awaited_once()

        if client == "AIOKafkaAdminClient":
            producer.assert_not_called()
            consumer.assert_not_called()
        else:
            target.stop.assert_awaited_once()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("client_id", '""'),
        ("group_id", '" "'),
        ("bootstrap_servers", '["host:99999"]'),
        ("bootstrap_servers", '["user:password@host:9092"]'),
        ("bootstrap_servers", "[]"),
        ("auto_commit_interval_ms", "0"),
        ("auto_offset_reset", '"invalid"'),
        ("enable_idempotence", "false"),
        ("acks", "1"),
        ("reevaluation_topic", '"guild.taskiq.reassessment.v1"'),
        ("reassessment_topic", '"invalid topic"'),
        ("sasl_password", '"test-password"'),
    ],
)
def test_invalid_taskiq_config(
    config_path: Path, field: str, value: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("KAFKA_SASL_USERNAME", raising=False)
    monkeypatch.delenv("KAFKA_SASL_PASSWORD", raising=False)
    lines = Path("config/config.toml").read_text().splitlines()
    lines = [line for line in lines if not line.startswith(f"{field} =")]
    lines.insert(lines.index("[taskiq]") + 1, f"{field} = {value}")
    config_path.write_text("\n".join(lines))

    with pytest.raises(ConfigError) as error:
        load_config(TaskiqKafkaSettings, "taskiq", config_path)

    assert "test-password" not in str(error.value)


def test_partial_taskiq_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "guild")
    monkeypatch.delenv("KAFKA_SASL_PASSWORD", raising=False)

    with pytest.raises(ConfigError, match="KAFKA_SASL_PASSWORD"):
        load_config(TaskiqKafkaSettings, "taskiq", "config/config.toml")
