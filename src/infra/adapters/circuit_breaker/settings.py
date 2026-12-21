from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CircuitBreakerSettings:
    failure_threshold: int = 3
    initial_delay_seconds: int = 5
    max_delay_seconds: int = 60
    backoff_multiplier: int = 2
    jitter_ratio: float = 0.2
