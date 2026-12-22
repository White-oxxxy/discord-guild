from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from src.infra.adapters.inbox_outbox.settings import InboxSettings
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.metrics.settings import ExporterSettings, MetricsSettings
from src.infra.adapters.taskiq.settings import (
    SchedulerSettings,
    SignalSenderSettings,
    TaskiqKafkaSettings,
    WorkerSettings,
)
from src.infra.config_loader import load_config
from src.infra.db.settings import CockroachSettings

type Process = Literal["commands", "scheduler", "worker", "exporter"]

_SECTIONS: dict[Process, tuple[str, ...]] = {
    "commands": ("logging", "cockroach", "taskiq", "sender", "inbox"),
    "exporter": ("logging", "cockroach", "exporter"),
    "scheduler": ("logging", "taskiq", "scheduler"),
    "worker": ("logging", "cockroach", "taskiq", "worker", "metrics"),
}


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Config:
    logging: LoggingConfig = field(default_factory=LoggingConfig)
    cockroach: CockroachSettings | None = None
    taskiq: TaskiqKafkaSettings | None = None
    inbox: InboxSettings | None = None
    sender: SignalSenderSettings | None = None
    scheduler: SchedulerSettings | None = None
    worker: WorkerSettings | None = None
    exporter: ExporterSettings | None = None
    metrics: MetricsSettings | None = None


def load_process_config(process: Process, path: str | Path | None = None) -> Config:
    return load_config(Config, _SECTIONS[process], path)
