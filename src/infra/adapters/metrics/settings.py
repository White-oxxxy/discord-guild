from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MetricsSettings:
    enabled: bool = False
    host: str = "127.0.0.1"
    port: int = 9108
    snapshot_timeout_seconds: float = 2.0


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ExporterSettings:
    host: str = "127.0.0.1"
    port: int = 9109
    backlog_interval_seconds: float = 30.0
    backlog_timeout_seconds: float = 5.0
