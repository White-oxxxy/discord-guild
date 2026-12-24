from pathlib import Path
from unittest.mock import AsyncMock, patch

import certifi
import pytest
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from faststream.confluent import KafkaBroker

from src.bootstrap.config import Config, Process, load_process_config
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.message_broker.factory import (
    KafkaAdminFactory,
    KafkaBrokerFactory,
    SchemaRegistryClientFactory,
)
from src.infra.adapters.message_broker.topology import KafkaRoutes
from src.infra.config_loader import load_config
from src.infra.exception import ConfigError


@pytest.mark.parametrize("process", ["consumer", "outbox"])
@pytest.mark.parametrize(
    ("path", "bootstrap", "url"),
    [
        ("config/config.toml", "127.0.0.1:9092", "http://127.0.0.1:8081"),
        ("config/docker.toml", "kafka:29092", "http://schema_registry:8081"),
    ],
)
def test_transport_config(
    process: Process,
    path: str,
    bootstrap: str,
    url: str,
    clear_kafka_credentials: None,
) -> None:
    config = load_process_config(process, path)

    assert config.kafka is not None
    assert config.kafka.bootstrap_servers == (bootstrap,)
    assert config.kafka.client_id == "discord-guild"
    assert config.schema_registry is not None
    assert config.schema_registry.url == url
    assert not config.schema_registry.auto_register
    assert config.taskiq is config.worker is config.sender is config.inbox is None


@pytest.mark.parametrize("process", ["commands", "scheduler", "worker", "exporter"])
def test_other_processes_ignore_registry(
    process: Process,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", "invalid")
    config = load_process_config(process, "config/config.toml")

    assert config.kafka is config.schema_registry is None


def test_transport_credentials(
    secure_transport: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    base, _ = secure_transport.read_text().split("[schema_registry]")
    secure_transport.write_text(base + '[schema_registry]\nurl = "https://registry"\n')
    monkeypatch.setenv("SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", "guild:registry-secret")

    config = load_process_config("consumer", secure_transport)

    assert config.kafka is not None
    assert config.kafka.sasl_username == "guild-user"
    assert config.kafka.sasl_password == "broker-secret"
    assert config.schema_registry is not None
    assert config.schema_registry.basic_auth_user_info == "guild:registry-secret"
    assert "secret" not in repr(config)
    assert "guild-user" not in repr(config)


@pytest.mark.parametrize(
    ("key", "value", "message"),
    [
        ("KAFKA_SASL_USERNAME", "private", "Set both"),
        ("SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", "user:private", "HTTPS"),
    ],
)
def test_invalid_credentials(
    key: str,
    value: str,
    message: str,
    monkeypatch: pytest.MonkeyPatch,
    clear_kafka_credentials: None,
) -> None:
    monkeypatch.setenv(key, value)

    with pytest.raises(ConfigError, match=message) as error:
        load_process_config("outbox", "config/config.toml")

    assert "private" not in str(error.value)


async def test_failed_connection_closes_clients(
    monkeypatch: pytest.MonkeyPatch, clear_kafka_credentials: None
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    with (
        patch.object(KafkaBrokerFactory, "create", autospec=True) as kafka,
        patch.object(SchemaRegistryClientFactory, "create", autospec=True) as registry,
    ):
        broker = kafka.return_value
        broker.connect = AsyncMock(side_effect=ConnectionError)
        broker.stop = AsyncMock()
        with pytest.raises(ConnectionError):
            async with create_container(process="consumer") as app:
                await app.get(AsyncSchemaRegistryClient)
                await app.get(KafkaBroker)

        broker.stop.assert_awaited_once()
        registry.return_value.__aexit__.assert_awaited_once()


@pytest.mark.parametrize(
    "section",
    [
        "[kafka]\nbootstrap_servers=[]",
        '[kafka]\nbootstrap_servers=["host:99999"]',
        '[kafka]\nbootstrap_servers=["user:private@host:9092"]',
        '[kafka]\nbootstrap_servers=["host:9092"]\nsasl_password="private"',
        '[kafka]\nbootstrap_servers=["host:9092"]\nacks=1',
        '[kafka]\nbootstrap_servers=["host:9092"]\nenable_idempotence=false',
        '[kafka]\nbootstrap_servers=["host:9092"]\npartitioner="random"',
        '[schema_registry]\nurl="https://user:private@registry"',
        '[schema_registry]\nurl="http://registry"\nbasic_auth_user_info="user:private"',
        '[schema_registry]\nurl="https://registry?key=private"',
    ],
)
def test_invalid_transport_settings(
    section: str, config_path: Path, clear_kafka_credentials: None
) -> None:
    config_path.write_text(
        section.replace("[kafka]", '[kafka]\nsecurity_protocol="PLAINTEXT"')
    )

    with pytest.raises(ConfigError) as error:
        load_config(Config, path=config_path)

    assert "private" not in str(error.value)


@pytest.mark.parametrize("process", ["consumer", "outbox"])
async def test_transport_requires_explicit_bindings(
    process: Process, monkeypatch: pytest.MonkeyPatch, clear_kafka_credentials: None
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    with patch.object(KafkaAdminFactory, "create") as admin:
        async with create_container(process=process) as app:
            with pytest.raises(ConfigError, match="kafka.topology"):
                await app.get(KafkaRoutes)

        admin.assert_not_called()


@pytest.mark.parametrize(
    ("protocol", "mechanism", "credentials", "ca"),
    [
        ("", "", False, ""),
        ("SASL_SSL", "SCRAM-SHA-512", False, "trusted"),
        ("SASL_SSL", "SCRAM-SHA-512", True, ""),
        ("SASL_SSL", "SCRAM-SHA-512", True, "missing"),
        ("SASL_SSL", "SCRAM-SHA-512", True, "invalid"),
        ("SASL_SSL", "PLAIN", True, "trusted"),
        ("SASL_SSL", "", True, "trusted"),
        ("PLAINTEXT", "", True, ""),
        ("PLAINTEXT", "", False, "trusted"),
    ],
)
def test_transport_rejects_unsafe_settings(
    protocol: str,
    mechanism: str,
    credentials: bool,
    ca: str,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    clear_kafka_credentials: None,
) -> None:
    if credentials:
        monkeypatch.setenv("KAFKA_SASL_USERNAME", "private-user")
        monkeypatch.setenv("KAFKA_SASL_PASSWORD", "private-password")

    lines = ["[kafka]", 'bootstrap_servers = ["localhost:19092"]']
    if protocol:
        lines.append(f'security_protocol = "{protocol}"')
    if mechanism:
        lines.append(f'sasl_mechanism = "{mechanism}"')
    if ca:
        location = Path(certifi.where()) if ca == "trusted" else config_path.parent / ca
        if ca == "invalid":
            location.write_text("invalid")
        lines.append(f'ssl_ca_location = "{location}"')

    config_path.write_text("\n".join(lines))
    with pytest.raises(ConfigError) as error:
        load_config(Config, path=config_path)

    assert "private" not in str(error.value)


@pytest.fixture
def secure_transport(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    clear_kafka_credentials: None,
) -> Path:
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "guild-user")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "broker-secret")
    config_path.write_text(f"""
[logging]
[cockroach]
host = "database"
database = "guild"
user = "app"
[kafka]
bootstrap_servers = ["broker:9093"]
security_protocol = "SASL_SSL"
sasl_mechanism = "SCRAM-SHA-512"
ssl_ca_location = "{certifi.where()}"
[schema_registry]
url = "https://registry:8443"
ssl_ca_location = "{certifi.where()}"
ssl_certificate_location = "cert.pem"
ssl_key_location = "private-key.pem"
""")
    return config_path


@pytest.mark.parametrize("process", ["consumer", "outbox"])
def test_registry_mtls(
    secure_transport: Path,
    process: Process,
) -> None:
    with patch("ssl.SSLContext.load_cert_chain") as verify:
        config = load_process_config(process, secure_transport)

    verify.assert_called_once_with("cert.pem", "private-key.pem", password=b"")
    assert config.schema_registry is not None
    assert "private-key.pem" not in repr(config)
    assert not config.schema_registry.auto_register

    with patch(
        "src.infra.adapters.message_broker.factory.AsyncSchemaRegistryClient"
    ) as client:
        SchemaRegistryClientFactory(_settings=config.schema_registry).create()

    client.assert_called_once_with(
        {
            "url": "https://registry:8443",
            "ssl.ca.location": certifi.where(),
            "ssl.certificate.location": "cert.pem",
            "ssl.key.location": "private-key.pem",
        }
    )


@pytest.mark.parametrize(
    ("field", "replacement", "expected"),
    [
        ("ssl_ca_location", "", "requires CA"),
        ("ssl_key_location", "", "requires CA"),
        ("ssl_certificate_location", "", "requires CA"),
        ("url", 'url = "http://registry"', "HTTPS"),
        ("url", 'url = "https://registry,http://other"', "schema_registry.url"),
        ("ssl_ca_location", 'ssl_ca_location = "missing.pem"', "TLS files"),
        ("ssl_key_location", 'ssl_key_location = "missing.pem"', "TLS files"),
        ("auto_register", "auto_register = true", "read-only"),
    ],
)
def test_invalid_registry_tls(
    secure_transport: Path,
    field: str,
    replacement: str,
    expected: str,
) -> None:
    base, section = secure_transport.read_text().split("[schema_registry]")
    lines = [line for line in section.splitlines() if not line.startswith(field)]
    secure_transport.write_text(
        base + "[schema_registry]\n" + "\n".join([*lines, replacement])
    )

    with pytest.raises(ConfigError, match=expected) as error:
        load_process_config("consumer", secure_transport)

    assert "private-key.pem" not in str(error.value)


def test_registry_rejects_mixed_authentication(
    secure_transport: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", "test:password")

    with pytest.raises(ConfigError, match="Basic Auth"):
        load_process_config("outbox", secure_transport)


def test_secure_transport_rejects_unprotected_registry(secure_transport: Path) -> None:
    base, _ = secure_transport.read_text().split("[schema_registry]")
    secure_transport.write_text(base + '[schema_registry]\nurl = "http://registry"\n')

    with pytest.raises(ConfigError, match="HTTPS"):
        load_process_config("outbox", secure_transport)
