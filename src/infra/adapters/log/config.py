from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class LoggingConfig:
    level: str = "INFO"
    format: str = "json"
