from dataclasses import dataclass, field
from typing import Literal

from src.infra.adapters.circuit_breaker.settings import CircuitBreakerSettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class TaskiqKafkaSettings:
    bootstrap_servers: tuple[str, ...]
    client_id: str
    group_id: str
    reassessment_topic: str
    reevaluation_topic: str
    auto_offset_reset: Literal["latest", "earliest"] = "latest"
    auto_commit_interval_ms: int = 5000
    acks: Literal["all", -1] = "all"
    enable_idempotence: bool = True
    sasl_username: str | None = field(default=None, repr=False)
    sasl_password: str | None = field(default=None, repr=False)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchedulerSettings:
    interval_seconds: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class WorkerSettings:
    batch_size: int
    batch_timeout_seconds: int
    signal_max_age_seconds: int
    shutdown_timeout_seconds: int
    circuit_breaker: CircuitBreakerSettings = field(
        default_factory=CircuitBreakerSettings
    )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SignalSenderSettings:
    interval_ms: int
    shutdown_timeout_seconds: int
