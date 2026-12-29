from ipaddress import ip_address

from src.infra.adapters.circuit_breaker.config_validator import (
    CircuitBreakerConfigValidator,
)
from src.infra.adapters.inbox_outbox.config.settings import (
    InboxSettings,
    OutboxWriteSettings,
)
from src.infra.adapters.inbox_outbox.writing.statement import MAX_ROWS
from src.infra.exception import ConfigError


class InboxConfigValidator:
    @staticmethod
    def validate(settings: InboxSettings) -> None:
        CircuitBreakerConfigValidator.validate(settings.circuit_breaker)

        barriers = settings.barriers

        if type(barriers.interval_seconds) is not int or barriers.interval_seconds < 1:
            raise ConfigError("Invalid inbox.barriers.interval_seconds")

        if (
            type(barriers.min_interval_ms) is not int
            or not 1 <= barriers.min_interval_ms <= barriers.interval_seconds * 1000
        ):
            raise ConfigError("Invalid inbox.barriers.min_interval_ms")

        if type(barriers.page_size) is not int or not 1 <= barriers.page_size <= 64:
            raise ConfigError("Invalid inbox.barriers.page_size")

        if settings.idle_interval_ms < 1:
            raise ConfigError("Invalid inbox.idle_interval_ms")

        if settings.error_interval_ms < 1:
            raise ConfigError("Invalid inbox.error_interval_ms")

        if settings.shutdown_timeout_seconds < 1:
            raise ConfigError("Invalid inbox.shutdown_timeout_seconds")

        try:
            ip_address(settings.metrics_host)
        except ValueError:
            raise ConfigError("Invalid inbox.metrics_host") from None

        for name, value, maximum in (
            ("metrics_port", settings.metrics_port, 65535),
            (
                "connection_setup_timeout_seconds",
                settings.connection_setup_timeout_seconds,
                60,
            ),
            ("query_timeout_delay_ms", settings.query_timeout_delay_ms, 60000),
            ("candidate_batch_size", settings.candidate_batch_size, 64),
            (
                "candidate_statement_timeout_ms",
                settings.candidate_statement_timeout_ms,
                60000,
            ),
            ("candidate_scan_budget_ms", settings.candidate_scan_budget_ms, 60000),
            (
                "candidate_retry_interval_ms",
                settings.candidate_retry_interval_ms,
                60000,
            ),
            ("candidate_ttl_ms", settings.candidate_ttl_ms, 60000),
            ("max_candidate_rounds", settings.max_candidate_rounds, 8),
            ("max_consecutive_claims", settings.max_consecutive_claims, 64),
            ("max_candidate_batches", settings.max_candidate_batches, 32),
        ):
            if type(value) is not int or not 1 <= value <= maximum:
                raise ConfigError(f"Invalid inbox.{name}")


class OutboxWriteConfigValidator:
    @staticmethod
    def validate(settings: OutboxWriteSettings) -> None:
        if type(settings.enabled) is not bool:
            raise ConfigError("Invalid outbox.write.enabled")

        if type(settings.max_rows) is not int or not 1 <= settings.max_rows <= MAX_ROWS:
            raise ConfigError("Invalid outbox.write.max_rows")

        if (
            type(settings.max_payload_bytes) is not int
            or settings.max_payload_bytes < 1
        ):
            raise ConfigError("Invalid outbox.write.max_payload_bytes")
