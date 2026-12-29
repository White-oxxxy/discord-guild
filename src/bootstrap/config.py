from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from src.infra.adapters.archive.settings import ArchiveSettings, InventorySettings
from src.infra.adapters.inbox_outbox.config.settings import (
    InboxSettings,
    OutboxSettings,
)
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.message_broker.settings import (
    KafkaSettings,
    SchemaRegistrySettings,
)
from src.infra.adapters.metrics.settings import ExporterSettings, MetricsSettings
from src.infra.adapters.s3.settings import S3Settings
from src.infra.adapters.taskiq.settings import (
    SchedulerSettings,
    SignalSenderSettings,
    TaskiqKafkaSettings,
    WorkerSettings,
)
from src.infra.config_loader import load_config
from src.infra.db.settings import CockroachSettings
from src.infra.exception import ConfigError

type Process = Literal[
    "commands",
    "consumer",
    "outbox",
    "scheduler",
    "worker",
    "exporter",
    "archive",
    "archive_build",
    "archive_cleanup",
]

_SECTIONS: dict[Process, tuple[str, ...]] = {
    "archive": ("logging", "s3", "archive"),
    "archive_build": ("logging", "cockroach", "inventory"),
    "archive_cleanup": ("inventory",),
    "consumer": ("logging", "cockroach", "kafka", "schema_registry"),
    "outbox": ("logging", "cockroach", "kafka", "schema_registry"),
    "commands": ("logging", "cockroach", "taskiq", "sender", "inbox", "outbox"),
    "exporter": ("logging", "cockroach", "exporter"),
    "scheduler": ("logging", "taskiq", "scheduler"),
    "worker": ("logging", "cockroach", "taskiq", "worker", "metrics", "outbox"),
}


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Config:
    logging: LoggingConfig = field(default_factory=LoggingConfig)
    s3: S3Settings | None = None
    archive: ArchiveSettings | None = None
    inventory: InventorySettings | None = None
    cockroach: CockroachSettings | None = None
    kafka: KafkaSettings | None = None
    schema_registry: SchemaRegistrySettings | None = None
    taskiq: TaskiqKafkaSettings | None = None
    inbox: InboxSettings | None = None
    outbox: OutboxSettings | None = None
    sender: SignalSenderSettings | None = None
    scheduler: SchedulerSettings | None = None
    worker: WorkerSettings | None = None
    exporter: ExporterSettings | None = None
    metrics: MetricsSettings | None = None


def load_process_config(process: Process, path: str | Path | None = None) -> Config:
    config = load_config(Config, _SECTIONS[process], path)

    if config.kafka and config.kafka.security_protocol == "SASL_SSL":
        registry = config.schema_registry

        if not registry or not (
            registry.ssl_certificate_location or registry.basic_auth_user_info
        ):
            raise ConfigError(
                "Secure Kafka requires authenticated HTTPS Schema Registry"
            )

    return config
