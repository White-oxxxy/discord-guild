import ssl
from pathlib import Path
from urllib.parse import urlsplit

from src.infra.adapters.message_broker.settings import (
    KafkaSecuritySettings,
    KafkaSettings,
    QuarantineRetrySettings,
    SchemaRegistrySettings,
)
from src.infra.exception import ConfigError


def validate_bootstrap_servers(servers: tuple[str, ...], *, section: str) -> None:
    if not servers:
        raise ConfigError(f"Missing {section}.bootstrap_servers")

    for server in servers:
        try:
            address = urlsplit(f"//{server}")
            port = address.port

        except ValueError:
            raise ConfigError(f"Invalid {section}.bootstrap_servers") from None

        if (
            not address.hostname
            or not port
            or address.username is not None
            or address.netloc != server
            or "," in server
            or any(c.isspace() for c in server)
        ):
            raise ConfigError(f"Invalid {section}.bootstrap_servers")


class KafkaSecurityConfigValidator:
    @staticmethod
    def validate(settings: KafkaSecuritySettings) -> None:
        if bool(settings.sasl_username) != bool(settings.sasl_password):
            raise ConfigError("Set both KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")

        if settings.security_protocol == "PLAINTEXT":
            if any(
                value is not None
                for value in (
                    settings.sasl_username,
                    settings.sasl_password,
                    settings.sasl_mechanism,
                    settings.ssl_ca_location,
                )
            ):
                raise ConfigError(
                    "PLAINTEXT cannot use Kafka credentials or TLS options"
                )

            return

        if (
            settings.security_protocol != "SASL_SSL"
            or settings.sasl_mechanism != "SCRAM-SHA-512"
        ):
            raise ConfigError("Kafka requires SASL_SSL with SCRAM-SHA-512")

        if not (
            settings.sasl_username
            and settings.sasl_username.strip()
            and settings.sasl_password
            and settings.sasl_password.strip()
        ):
            raise ConfigError("Set both KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")

        if not settings.ssl_ca_location:
            raise ConfigError("Missing Kafka ssl_ca_location")

        try:
            if not Path(settings.ssl_ca_location).is_file():
                raise ConfigError("Missing Kafka CA file")

            ssl.create_default_context(cafile=settings.ssl_ca_location)

        except (OSError, ValueError):
            raise ConfigError("Invalid Kafka CA file") from None


class QuarantineRetryConfigValidator:
    @staticmethod
    def validate(settings: QuarantineRetrySettings) -> None:
        if (
            type(settings.poll_interval_seconds) is not int
            or settings.poll_interval_seconds < 1
        ):
            raise ConfigError("Invalid kafka.quarantine.poll_interval_seconds")

        if type(settings.max_attempts) is not int or settings.max_attempts < 1:
            raise ConfigError("Invalid kafka.quarantine.max_attempts")

        if (
            type(settings.initial_delay_seconds) is not int
            or settings.initial_delay_seconds < 1
        ):
            raise ConfigError("Invalid kafka.quarantine.initial_delay_seconds")

        if (
            type(settings.max_delay_seconds) is not int
            or settings.max_delay_seconds < settings.initial_delay_seconds
        ):
            raise ConfigError("Invalid kafka.quarantine.max_delay_seconds")


class KafkaConfigValidator:
    @staticmethod
    def validate(settings: KafkaSettings) -> None:
        if settings.metadata_refresh_ms <= 0:
            raise ConfigError("Invalid kafka.metadata_refresh_ms")

        if settings.metadata_timeout_ms <= 0:
            raise ConfigError("Invalid kafka.metadata_timeout_ms")

        if (
            type(settings.assignment_max_attempts) is not int
            or settings.assignment_max_attempts < 1
        ):
            raise ConfigError("Invalid kafka.assignment_max_attempts")

        if not settings.client_id.strip():
            raise ConfigError("Invalid kafka.client_id")

        if not settings.group_id.strip():
            raise ConfigError("Invalid kafka.group_id")

        if settings.idle_interval_ms <= 0 or settings.error_interval_ms <= 0:
            raise ConfigError("Kafka intervals must be positive")

        validate_bootstrap_servers(settings.bootstrap_servers, section="kafka")
        KafkaSecurityConfigValidator.validate(settings)
        QuarantineRetryConfigValidator.validate(settings.quarantine)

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
