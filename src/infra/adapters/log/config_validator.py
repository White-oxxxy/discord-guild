import logging

from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.exception import LoggingConfigurationException


class LoggingConfigValidator:
    @staticmethod
    def validate(settings: LoggingConfig) -> None:
        if settings.level not in logging.getLevelNamesMapping():
            raise LoggingConfigurationException()

        if settings.format not in ("json", "console"):
            raise LoggingConfigurationException()
