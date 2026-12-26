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

        for name, value in (
            ("pool_size", settings.pool_size),
            ("pool_timeout_seconds", settings.pool_timeout_seconds),
            ("connect_timeout_seconds", settings.connect_timeout_seconds),
            ("command_timeout_seconds", settings.command_timeout_seconds),
        ):
            if type(value) is not int or value < 1:
                raise ConfigError(f"Invalid cockroach.{name}")

        if type(settings.max_overflow) is not int or settings.max_overflow < 0:
            raise ConfigError("Invalid cockroach.max_overflow")

        for name, level in (
            ("read_isolation_level", settings.read_isolation_level),
            ("inbox_page_isolation_level", settings.inbox_page_isolation_level),
        ):
            if level not in ("SERIALIZABLE", "READ COMMITTED"):
                raise ConfigError(f"Invalid cockroach.{name}")

        retry = settings.retry

        if retry.max_attempts < 1:
            raise ConfigError("Invalid cockroach.retry.max_attempts")

        if retry.initial_delay_ms < 1:
            raise ConfigError("Invalid cockroach.retry.initial_delay_ms")

        if retry.max_delay_ms < retry.initial_delay_ms:
            raise ConfigError("Invalid cockroach.retry.max_delay_ms")
