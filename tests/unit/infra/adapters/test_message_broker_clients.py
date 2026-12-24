from unittest.mock import patch

import certifi
import pytest

from src.infra.adapters.message_broker import factory
from src.infra.adapters.message_broker.settings import (
    KafkaSettings,
    SchemaRegistrySettings,
)


@pytest.mark.parametrize("outgoing", [True, False])
def test_kafka_sasl_settings(outgoing: bool) -> None:
    settings = KafkaSettings(
        bootstrap_servers=("one:9093", "two:9093"),
        client_id="guild-outbox",
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-512",
        ssl_ca_location=certifi.where(),
        sasl_username="guild",
        sasl_password="test-password",
        partitioner="consistent",
        acks=-1,
    )

    with patch.object(factory, "KafkaBroker") as broker:
        factory.KafkaBrokerFactory(_settings=settings).create(outgoing=outgoing)

    options = broker.call_args.kwargs
    assert options["bootstrap_servers"] == settings.bootstrap_servers
    assert options["client_id"] == settings.client_id
    assert options["partitioner"] == "consistent"
    assert options["enable_idempotence"] is outgoing
    assert options["acks"] == -1
    security = options["config"]
    assert security == {
        "security.protocol": "sasl_ssl",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": "guild",
        "sasl.password": "test-password",
        "ssl.ca.location": certifi.where(),
        "ssl.endpoint.identification.algorithm": "https",
        "enable.ssl.certificate.verification": True,
    }

    with patch.object(factory, "AdminClient") as admin:
        factory.KafkaAdminFactory(_settings=settings).create()

    assert admin.call_args.args[0].items() >= security.items()


def test_registry_basic_auth() -> None:
    settings = SchemaRegistrySettings(
        url="https://registry", basic_auth_user_info="guild:test-password"
    )

    with patch.object(factory, "AsyncSchemaRegistryClient") as registry:
        factory.SchemaRegistryClientFactory(_settings=settings).create()

    registry.assert_called_once_with(
        {"url": settings.url, "basic.auth.user.info": "guild:test-password"}
    )
