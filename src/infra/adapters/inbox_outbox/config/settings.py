from dataclasses import dataclass, field

from src.infra.adapters.circuit_breaker.settings import CircuitBreakerSettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxCircuitBreakerSettings(CircuitBreakerSettings):
    failure_threshold: int = 2
    initial_delay_seconds: int = 2
    max_delay_seconds: int = 4
    jitter_ratio: float = 0.4


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BarrierReconciliationSettings:
    interval_seconds: int = 10
    min_interval_ms: int = 500
    page_size: int = 16


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxSettings:
    idle_interval_ms: int
    error_interval_ms: int
    shutdown_timeout_seconds: int
    connection_setup_timeout_seconds: int = 2
    query_timeout_delay_ms: int = 10000
    candidate_batch_size: int = 16
    candidate_statement_timeout_ms: int = 150
    candidate_scan_budget_ms: int = 1000
    candidate_retry_interval_ms: int = 50
    candidate_ttl_ms: int = 1000
    max_candidate_rounds: int = 2
    max_consecutive_claims: int = 8
    max_candidate_batches: int = 8
    metrics_enabled: bool = False
    metrics_host: str = "127.0.0.1"
    metrics_port: int = 9110
    barriers: BarrierReconciliationSettings = field(
        default_factory=BarrierReconciliationSettings,
    )
    circuit_breaker: InboxCircuitBreakerSettings = field(
        default_factory=InboxCircuitBreakerSettings,
    )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class OutboxWriteSettings:
    enabled: bool
    max_rows: int
    max_payload_bytes: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class OutboxSettings:
    write: OutboxWriteSettings
