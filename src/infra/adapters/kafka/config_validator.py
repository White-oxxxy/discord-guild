import ssl
from pathlib import Path

from src.infra.adapters.kafka.settings import KafkaSecuritySettings
from src.infra.exception import ConfigError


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
