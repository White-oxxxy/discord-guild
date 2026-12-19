from dishka import Provider, Scope, provide

from src.bootstrap.config import Config
from src.infra.adapters.log.config import LoggingConfig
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
    def cockroach(self, config: Config) -> CockroachSettings:
        if config.cockroach is None:
            raise ConfigError("Missing configuration section cockroach")

        return config.cockroach
