import re
from urllib.parse import urlsplit

from src.infra.adapters.circuit_breaker.config_validator import (
    CircuitBreakerConfigValidator,
)
from src.infra.adapters.taskiq.settings import (
    SchedulerSettings,
    SignalSenderSettings,
    TaskiqKafkaSettings,
    WorkerSettings,
)
from src.infra.exception import ConfigError


class TaskiqKafkaConfigValidator:
    @staticmethod
    def validate(settings: TaskiqKafkaSettings) -> None:
        if not settings.client_id.strip():
            raise ConfigError("Invalid taskiq.client_id")

        if not settings.group_id.strip():
            raise ConfigError("Invalid taskiq.group_id")

        if not settings.bootstrap_servers:
            raise ConfigError("Missing taskiq.bootstrap_servers")

        for server in settings.bootstrap_servers:
            try:
                address = urlsplit(f"//{server}")
                port = address.port

            except ValueError:
                raise ConfigError("Invalid taskiq.bootstrap_servers") from None

            if (
                not address.hostname
                or not port
                or address.username is not None
                or address.netloc != server
                or "," in server
                or any(c.isspace() for c in server)
            ):
                raise ConfigError("Invalid taskiq.bootstrap_servers")

        if bool(settings.sasl_username) != bool(settings.sasl_password):
            raise ConfigError("Set both KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")

        if settings.auto_commit_interval_ms <= 0:
            raise ConfigError("Invalid taskiq.auto_commit_interval_ms")

        if not settings.enable_idempotence:
            raise ConfigError("Taskiq Kafka requires enable_idempotence")

        for topic in (settings.reassessment_topic, settings.reevaluation_topic):
            if topic in (".", "..") or not re.fullmatch(
                r"[a-zA-Z0-9._-]{1,249}", topic
            ):
                raise ConfigError("Invalid Taskiq Kafka topic")

        if settings.reassessment_topic == settings.reevaluation_topic:
            raise ConfigError("Taskiq Kafka topics must be distinct")


class SchedulerConfigValidator:
    @staticmethod
    def validate(settings: SchedulerSettings) -> None:
        if settings.interval_seconds < 1:
            raise ConfigError("Invalid scheduler.interval_seconds")


class WorkerConfigValidator:
    @staticmethod
    def validate(settings: WorkerSettings) -> None:
        if settings.batch_size < 1:
            raise ConfigError("Invalid worker.batch_size")

        if settings.batch_timeout_seconds < 1:
            raise ConfigError("Invalid worker.batch_timeout_seconds")

        if settings.signal_max_age_seconds < 1:
            raise ConfigError("Invalid worker.signal_max_age_seconds")

        if settings.shutdown_timeout_seconds < 1:
            raise ConfigError("Invalid worker.shutdown_timeout_seconds")

        CircuitBreakerConfigValidator.validate(settings.circuit_breaker)


class SignalSenderConfigValidator:
    @staticmethod
    def validate(settings: SignalSenderSettings) -> None:
        if settings.interval_ms < 1:
            raise ConfigError("Invalid sender.interval_ms")

        if settings.shutdown_timeout_seconds < 1:
            raise ConfigError("Invalid sender.shutdown_timeout_seconds")
