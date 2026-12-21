from src.infra.adapters.circuit_breaker.settings import CircuitBreakerSettings
from src.infra.exception import ConfigError


class CircuitBreakerConfigValidator:
    @staticmethod
    def validate(settings: CircuitBreakerSettings) -> None:
        if settings.failure_threshold < 1:
            raise ConfigError("Invalid circuit_breaker.failure_threshold")

        if settings.initial_delay_seconds < 1:
            raise ConfigError("Invalid circuit_breaker.initial_delay_seconds")

        if settings.max_delay_seconds < settings.initial_delay_seconds:
            raise ConfigError("Invalid circuit_breaker.max_delay_seconds")

        if settings.backoff_multiplier < 1:
            raise ConfigError("Invalid circuit_breaker.backoff_multiplier")

        if not 0 <= settings.jitter_ratio < 1:
            raise ConfigError("Invalid circuit_breaker.jitter_ratio")
