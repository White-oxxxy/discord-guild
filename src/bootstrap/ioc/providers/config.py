from dishka import Provider, Scope, provide

from src.bootstrap.config import Config
from src.infra.adapters.archive.settings import ArchiveSettings, InventorySettings
from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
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


class ConfigProvider(Provider):
    def __init__(self, config: Config | None = None) -> None:
        super().__init__()
        self._config = config

    @provide(scope=Scope.APP)
    def config(self) -> Config:
        return self._config or load_config(Config)

    @provide(scope=Scope.APP)
    def logging(self, config: Config) -> LoggingConfig:
        return config.logging

    @provide(scope=Scope.APP)
    def s3(self, config: Config) -> S3Settings:
        if config.s3 is None:
            raise ConfigError("Missing configuration section s3")

        return config.s3

    @provide(scope=Scope.APP)
    def archive(self, config: Config) -> ArchiveSettings:
        if config.archive is None:
            raise ConfigError("Missing configuration section archive")

        return config.archive

    @provide(scope=Scope.APP)
    def inventory(self, config: Config) -> InventorySettings:
        if config.inventory is None:
            raise ConfigError("Missing configuration section inventory")

        return config.inventory

    @provide(scope=Scope.APP)
    def cockroach(self, config: Config) -> CockroachSettings:
        if config.cockroach is None:
            raise ConfigError("Missing configuration section cockroach")

        return config.cockroach

    @provide(scope=Scope.APP)
    def kafka(self, config: Config) -> KafkaSettings:
        if config.kafka is None:
            raise ConfigError("Missing configuration section kafka")

        return config.kafka

    @provide(scope=Scope.APP)
    def schema_registry(self, config: Config) -> SchemaRegistrySettings:
        if config.schema_registry is None:
            raise ConfigError("Missing configuration section schema_registry")

        return config.schema_registry

    @provide(scope=Scope.APP)
    def taskiq(self, config: Config) -> TaskiqKafkaSettings:
        if config.taskiq is None:
            raise ConfigError("Missing configuration section taskiq")

        return config.taskiq

    @provide(scope=Scope.APP)
    def scheduler(self, config: Config) -> SchedulerSettings:
        if config.scheduler is None:
            raise ConfigError("Missing configuration section scheduler")

        return config.scheduler

    @provide(scope=Scope.APP)
    def worker(self, config: Config) -> WorkerSettings:
        if config.worker is None:
            raise ConfigError("Missing configuration section worker")

        return config.worker

    @provide(scope=Scope.APP)
    def metrics(self, config: Config) -> MetricsSettings:
        if config.metrics is None:
            raise ConfigError("Missing configuration section metrics")

        return config.metrics

    @provide(scope=Scope.APP)
    def exporter(self, config: Config) -> ExporterSettings:
        if config.exporter is None:
            raise ConfigError("Missing configuration section exporter")

        return config.exporter

    @provide(scope=Scope.APP)
    def sender(self, config: Config) -> SignalSenderSettings:
        if config.sender is None:
            raise ConfigError("Missing configuration section sender")

        return config.sender

    @provide(scope=Scope.APP)
    def inbox(self, config: Config) -> InboxSettings:
        if config.inbox is None:
            raise ConfigError("Missing configuration section inbox")

        return config.inbox
