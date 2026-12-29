import os
import tomllib
from collections.abc import Callable
from dataclasses import is_dataclass, replace
from pathlib import Path

from adaptix import (
    Chain,
    DebugTrail,
    ExtraForbid,
    Provider,
    Retort,
    loader,
    name_mapping,
)
from adaptix.load_error import (
    ExtraFieldsLoadError,
    LoadError,
    NoRequiredFieldsLoadError,
    UnionLoadError,
)
from adaptix.struct_trail import get_trail

from src.infra.adapters.archive.config_validator import (
    ArchiveConfigValidator,
    InventoryConfigValidator,
)
from src.infra.adapters.archive.settings import ArchiveSettings, InventorySettings
from src.infra.adapters.inbox_outbox.config.settings import (
    InboxSettings,
    OutboxWriteSettings,
)
from src.infra.adapters.inbox_outbox.config.validator import (
    InboxConfigValidator,
    OutboxWriteConfigValidator,
)
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.config_validator import LoggingConfigValidator
from src.infra.adapters.message_broker.config_validator import (
    KafkaConfigValidator,
    SchemaRegistryConfigValidator,
)
from src.infra.adapters.message_broker.settings import (
    KafkaSettings,
    SchemaRegistrySettings,
)
from src.infra.adapters.metrics.config_validator import MetricsConfigValidator
from src.infra.adapters.metrics.settings import ExporterSettings, MetricsSettings
from src.infra.adapters.s3.config_validator import S3ConfigValidator
from src.infra.adapters.s3.settings import S3Settings
from src.infra.adapters.taskiq.config_validator import (
    SchedulerConfigValidator,
    SignalSenderConfigValidator,
    TaskiqKafkaConfigValidator,
    WorkerConfigValidator,
)
from src.infra.adapters.taskiq.settings import (
    SchedulerSettings,
    SignalSenderSettings,
    TaskiqKafkaSettings,
    WorkerSettings,
)
from src.infra.db.config_validator import CockroachConfigValidator
from src.infra.db.settings import CockroachSettings
from src.infra.exception import ConfigError
from src.infra.projections.control.config_validator import (
    ProjectionSignalConfigValidator,
)
from src.infra.projections.control.settings import ProjectionSignalSettings

DEFAULT_CONFIG_PATH = "./config/config.toml"


def _section[T](
    config_type: type[T],
    validate: Callable[[T], None],
    **secrets: str,
) -> tuple[Provider, ...]:
    def prepare(settings: T) -> T:
        if secrets:
            if not is_dataclass(settings) or isinstance(settings, type):
                raise TypeError("Expected configuration dataclass")

            values = {field: os.getenv(name) or None for field, name in secrets.items()}
            settings = replace(settings, **values)

        validate(settings)

        return settings

    providers = [loader(config_type, prepare, chain=Chain.LAST)]

    if secrets:
        providers.append(name_mapping(config_type, skip=tuple(secrets)))

    return tuple(providers)


_retort = Retort(
    recipe=[
        *_section(ArchiveSettings, ArchiveConfigValidator.validate),
        *_section(InventorySettings, InventoryConfigValidator.validate),
        *_section(
            S3Settings,
            S3ConfigValidator.validate,
            access_key_id="AWS_ACCESS_KEY_ID",
            secret_access_key="AWS_SECRET_ACCESS_KEY",
            session_token="AWS_SESSION_TOKEN",
        ),
        *_section(
            KafkaSettings,
            KafkaConfigValidator.validate,
            sasl_username="KAFKA_SASL_USERNAME",
            sasl_password="KAFKA_SASL_PASSWORD",
        ),
        *_section(
            SchemaRegistrySettings,
            SchemaRegistryConfigValidator.validate,
            basic_auth_user_info="SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO",
        ),
        *_section(InboxSettings, InboxConfigValidator.validate),
        *_section(OutboxWriteSettings, OutboxWriteConfigValidator.validate),
        *_section(SchedulerSettings, SchedulerConfigValidator.validate),
        *_section(SignalSenderSettings, SignalSenderConfigValidator.validate),
        *_section(ProjectionSignalSettings, ProjectionSignalConfigValidator.validate),
        *_section(WorkerSettings, WorkerConfigValidator.validate),
        *_section(LoggingConfig, LoggingConfigValidator.validate),
        *_section(ExporterSettings, MetricsConfigValidator.validate_exporter),
        *_section(MetricsSettings, MetricsConfigValidator.validate),
        *_section(
            TaskiqKafkaSettings,
            TaskiqKafkaConfigValidator.validate,
            sasl_username="KAFKA_SASL_USERNAME",
            sasl_password="KAFKA_SASL_PASSWORD",
        ),
        *_section(
            CockroachSettings,
            CockroachConfigValidator.validate,
            password="COCKROACH_PASSWORD",
        ),
        name_mapping(extra_in=ExtraForbid()),
    ],
    debug_trail=DebugTrail.DISABLE,
)


def load_config[T](
    config_type: type[T],
    config_scope: str | tuple[str, ...] | None = None,
    path: str | Path | None = None,
) -> T:
    if path is None:
        path = os.getenv("CONFIG_PATH", DEFAULT_CONFIG_PATH)

    try:
        with Path(path).open("rb") as file:
            document: dict[str, object] = tomllib.load(file)
    except OSError:
        raise ConfigError(f"Cannot read TOML configuration at {path}") from None
    except ValueError:
        raise ConfigError(f"Invalid TOML configuration at {path}") from None

    data: object = document

    if isinstance(config_scope, tuple):
        for section in config_scope:
            if section not in document:
                raise ConfigError(f"Missing configuration section {section}")

        data = {section: document[section] for section in config_scope}
    elif config_scope is not None:
        if config_scope not in document:
            raise ConfigError(f"Missing configuration section {config_scope}")

        data = document[config_scope]

    try:
        return _retort.load(data, config_type)
    except LoadError:
        pass

    try:
        return _retort.replace(debug_trail=DebugTrail.FIRST).load(data, config_type)
    except LoadError as err:
        parts = [config_scope] if isinstance(config_scope, str) else []
        parts.extend(map(str, get_trail(err)))

        if isinstance(err, UnionLoadError):
            err = err.exceptions[-1]
            parts.extend(map(str, get_trail(err)))

        if isinstance(err, (NoRequiredFieldsLoadError, ExtraFieldsLoadError)):
            parts.append(", ".join(sorted(err.fields)))

        location = ".".join(parts) or config_type.__name__

        raise ConfigError(f"Invalid configuration at {location}") from None
