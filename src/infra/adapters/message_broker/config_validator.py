import ssl
from urllib.parse import urlsplit

from src.infra.adapters.kafka.config_validator import KafkaSecurityConfigValidator
from src.infra.adapters.message_broker.settings import (
    KafkaSettings,
    SchemaRegistrySettings,
)
from src.infra.exception import ConfigError


class KafkaConfigValidator:
    @staticmethod
    def validate(settings: KafkaSettings) -> None:
        if settings.metadata_refresh_ms <= 0:
            raise ConfigError("Invalid kafka.metadata_refresh_ms")

        if settings.metadata_timeout_ms <= 0:
            raise ConfigError("Invalid kafka.metadata_timeout_ms")

        if not settings.client_id.strip():
            raise ConfigError("Invalid kafka.client_id")
        if not settings.group_id.strip():
            raise ConfigError("Invalid kafka.group_id")

        if settings.idle_interval_ms <= 0 or settings.error_interval_ms <= 0:
            raise ConfigError("Kafka intervals must be positive")

        if not settings.bootstrap_servers:
            raise ConfigError("Missing kafka.bootstrap_servers")
        for server in settings.bootstrap_servers:
            try:
                address = urlsplit(f"//{server}")
                port = address.port
            except ValueError:
                raise ConfigError("Invalid kafka.bootstrap_servers") from None
            if (
                not address.hostname
                or not port
                or address.username is not None
                or address.netloc != server
                or "," in server
                or any(c.isspace() for c in server)
            ):
                raise ConfigError("Invalid kafka.bootstrap_servers")

        KafkaSecurityConfigValidator.validate(settings)

        if settings.partitioner not in ("consistent", "consistent_random"):
            raise ConfigError("Kafka partitioner must use CRC32")
        if not settings.enable_idempotence:
            raise ConfigError("Kafka requires enable_idempotence")
        if settings.acks not in ("all", -1):
            raise ConfigError("Kafka requires acks=all")


class SchemaRegistryConfigValidator:
    @staticmethod
    def validate(settings: SchemaRegistrySettings) -> None:
        try:
            address = urlsplit(settings.url)
            port = address.port
        except ValueError:
            raise ConfigError("Invalid schema_registry.url") from None
        if (
            address.scheme not in ("https", "http")
            or not address.hostname
            or port == 0
            or address.username is not None
            or address.query
            or "," in settings.url
            or address.fragment
            or any(c.isspace() for c in settings.url)
        ):
            raise ConfigError("Invalid schema_registry.url")

        tls = (
            settings.ssl_ca_location,
            settings.ssl_certificate_location,
            settings.ssl_key_location,
        )

        if any(path is not None for path in tls):
            if address.scheme != "https":
                raise ConfigError("Schema Registry mTLS requires HTTPS")

            SchemaRegistryConfigValidator._validate_mtls(settings)
            return

        if settings.basic_auth_user_info:
            if address.scheme != "https":
                raise ConfigError("Schema Registry basic authentication requires HTTPS")

            user, _, password = settings.basic_auth_user_info.partition(":")
            if not user or not password:
                raise ConfigError("Invalid SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO")

    @staticmethod
    def _validate_mtls(settings: SchemaRegistrySettings) -> None:
        if settings.basic_auth_user_info:
            raise ConfigError("Schema Registry cannot combine mTLS and Basic Auth")

        if settings.auto_register:
            raise ConfigError("Guild mTLS requires read-only Schema Registry access")

        if not (
            settings.ssl_ca_location
            and settings.ssl_certificate_location
            and settings.ssl_key_location
        ):
            raise ConfigError("Schema Registry mTLS requires CA, certificate and key")

        try:
            context = ssl.create_default_context(cafile=settings.ssl_ca_location)
            context.load_cert_chain(
                settings.ssl_certificate_location,
                settings.ssl_key_location,
                password=b"",
            )
        except (OSError, ValueError):
            raise ConfigError("Invalid Schema Registry TLS files") from None
