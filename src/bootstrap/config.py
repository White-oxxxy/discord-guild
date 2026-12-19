from dataclasses import dataclass, field

from src.infra.adapters.log.config import LoggingConfig
from src.infra.db.settings import CockroachSettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Config:
    logging: LoggingConfig = field(default_factory=LoggingConfig)
    cockroach: CockroachSettings | None = None
