from ipaddress import ip_address
from math import isfinite

from src.infra.adapters.metrics.settings import ExporterSettings, MetricsSettings
from src.infra.exception import ConfigError


class MetricsConfigValidator:
    @staticmethod
    def validate(settings: MetricsSettings) -> None:
        MetricsConfigValidator._address(settings.host, settings.port, "metrics")

        timeout = settings.snapshot_timeout_seconds

        if not isfinite(timeout) or timeout <= 0:
            raise ConfigError("Invalid metrics.snapshot_timeout_seconds")

    @staticmethod
    def _address(host: str, port: int, section: str) -> None:
        try:
            ip_address(host)
        except ValueError:
            raise ConfigError(f"Invalid {section}.host") from None

        if not 1 <= port <= 65535:
            raise ConfigError(f"Invalid {section}.port")

    @staticmethod
    def validate_exporter(settings: ExporterSettings) -> None:
        MetricsConfigValidator._address(settings.host, settings.port, "exporter")

        interval = settings.backlog_interval_seconds

        if not isfinite(interval) or interval <= 0:
            raise ConfigError("Invalid exporter.backlog_interval_seconds")

        timeout = settings.backlog_timeout_seconds

        if not isfinite(timeout) or timeout <= 0:
            raise ConfigError("Invalid exporter.backlog_timeout_seconds")
