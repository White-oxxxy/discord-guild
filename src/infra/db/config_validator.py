from src.infra.db.settings import CockroachSettings
from src.infra.exception import ConfigError


class CockroachConfigValidator:
    @staticmethod
    def validate(settings: CockroachSettings) -> None:
        if not settings.host.strip() or any(c in settings.host for c in "/@?# "):
            raise ConfigError("Invalid cockroach.host")

        if not 1 <= settings.port <= 65535:
            raise ConfigError("Invalid cockroach.port")

        if not settings.database.strip():
            raise ConfigError("Invalid cockroach.database")

        if not settings.user.strip():
            raise ConfigError("Invalid cockroach.user")

        retry = settings.retry

        if retry.max_attempts < 1:
            raise ConfigError("Invalid cockroach.retry.max_attempts")

        if retry.initial_delay_ms < 1:
            raise ConfigError("Invalid cockroach.retry.initial_delay_ms")

        if retry.max_delay_ms < retry.initial_delay_ms:
            raise ConfigError("Invalid cockroach.retry.max_delay_ms")
