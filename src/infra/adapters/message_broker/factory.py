from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, cast

from confluent_kafka.admin import AdminClient
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from faststream.confluent import KafkaBroker
from faststream.confluent.helpers.config import ConfluentConfig

from src.infra.adapters.message_broker.partitions.types import AcquirePartitions
from src.infra.adapters.message_broker.settings import (
    KafkaSettings,
    SchemaRegistrySettings,
)
from src.infra.adapters.message_broker.subscriber import (
    KafkaConsumer,
)
from src.infra.exception import ConfigError

if TYPE_CHECKING:
    from src.infra.adapters.message_broker.assignment import KafkaAssignment


def _security_config(settings: KafkaSettings) -> ConfluentConfig:
    if settings.security_protocol == "PLAINTEXT":
        return {"security.protocol": "plaintext"}

    if (
        not settings.sasl_username
        or not settings.sasl_password
        or not settings.ssl_ca_location
        or not settings.sasl_mechanism
    ):
        raise ConfigError("Incomplete Kafka security settings")

    return {
        "security.protocol": "sasl_ssl",
        "sasl.mechanism": settings.sasl_mechanism,
        "sasl.username": settings.sasl_username,
        "sasl.password": settings.sasl_password,
        "ssl.ca.location": settings.ssl_ca_location,
        "ssl.endpoint.identification.algorithm": "https",
        "enable.ssl.certificate.verification": True,
    }


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaBrokerFactory:
    _settings: KafkaSettings

    def create(self, *, outgoing: bool) -> KafkaBroker:
        settings = self._settings
        return KafkaBroker(
            bootstrap_servers=settings.bootstrap_servers,
            client_id=settings.client_id,
            config=_security_config(settings),
            protocol="kafka-secure"
            if settings.security_protocol == "SASL_SSL"
            else "kafka",
            partitioner=settings.partitioner,
            allow_auto_create_topics=False,
            enable_idempotence=outgoing and settings.enable_idempotence,
            acks=settings.acks,
        )

    @staticmethod
    def configure_consumer(
        broker: KafkaBroker,
        assignment: KafkaAssignment,
        *,
        acquire: AcquirePartitions | None = None,
    ) -> None:
        config = broker.config.broker_config
        config.builder = partial(
            KafkaConsumer,
            config=config.connection_config,
            admin_service=config.admin,
            logger=config.logger,
            assignment=assignment,
            acquire=acquire,
        )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaRegistryClientFactory:
    _settings: SchemaRegistrySettings

    def create(self) -> AsyncSchemaRegistryClient:
        settings = self._settings
        config = {"url": settings.url}
        if settings.basic_auth_user_info:
            config["basic.auth.user.info"] = settings.basic_auth_user_info

        if settings.ssl_ca_location:
            config["ssl.ca.location"] = settings.ssl_ca_location

        if settings.ssl_certificate_location:
            config["ssl.certificate.location"] = settings.ssl_certificate_location

        if settings.ssl_key_location:
            config["ssl.key.location"] = settings.ssl_key_location

        return AsyncSchemaRegistryClient(config)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaAdminFactory:
    _settings: KafkaSettings

    def create(self) -> AdminClient:
        settings = self._settings
        config = {
            "bootstrap.servers": ",".join(settings.bootstrap_servers),
            "client.id": settings.client_id,
            "allow.auto.create.topics": False,
        }

        security = cast(dict[str, str | bool], _security_config(settings))
        return AdminClient({**config, **security})
