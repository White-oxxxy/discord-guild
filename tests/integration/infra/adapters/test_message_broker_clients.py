from pathlib import Path

import pytest
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from faststream.confluent import KafkaBroker

from src.bootstrap.config import Process
from src.bootstrap.ioc.container import create_container


@pytest.mark.parametrize("process", ["consumer", "outbox"])
async def test_transport_connections(
    process: Process,
    kafka: str,
    schema_registry: str,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    clear_kafka_credentials: None,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    config_path.write_text(f"""
[logging]
[cockroach]
host = "database"
database = "guild"
user = "app"
[kafka]
security_protocol = "PLAINTEXT"
bootstrap_servers = ["{kafka}"]
[schema_registry]
url = "{schema_registry}"
""")

    async with create_container(process=process) as app:
        broker = await app.get(KafkaBroker)
        registry = await app.get(AsyncSchemaRegistryClient)

        assert await broker.ping(timeout=5)
        assert isinstance(await registry.get_subjects(), list)

        async with app() as request:
            assert await request.get(KafkaBroker) is broker
            assert await request.get(AsyncSchemaRegistryClient) is registry

    assert not await broker.ping(timeout=1)
