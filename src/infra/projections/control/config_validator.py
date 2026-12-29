from src.infra.exception import ConfigError
from src.infra.projections.control.settings import ProjectionSignalSettings


class ProjectionSignalConfigValidator:
    @staticmethod
    def validate(settings: ProjectionSignalSettings) -> None:
        if type(settings.interval_ms) is not int or settings.interval_ms < 1:
            raise ConfigError("Invalid projection_signals.interval_ms")

        if type(settings.max_signals) is not int or settings.max_signals < 1:
            raise ConfigError("Invalid projection_signals.max_signals")
