from dishka import AsyncContainer, Provider, make_async_container

from src.bootstrap.config import Config, Process, load_process_config
from src.bootstrap.ioc.providers.application.commands import CommandsProvider
from src.bootstrap.ioc.providers.config import ConfigProvider
from src.bootstrap.ioc.providers.domain import DomainProvider
from src.bootstrap.ioc.providers.infra.archive import (
    ArchiveProvider,
    InventoryCleanupProvider,
    InventoryProvider,
)
from src.bootstrap.ioc.providers.infra.convertors import ConvertorsProvider
from src.bootstrap.ioc.providers.infra.database import DatabaseProvider
from src.bootstrap.ioc.providers.infra.db_convertors import DatabaseConvertorsProvider
from src.bootstrap.ioc.providers.infra.event_bus import EventBusProvider
from src.bootstrap.ioc.providers.infra.event_store import EventStoreProvider
from src.bootstrap.ioc.providers.infra.exporter import ExporterProvider
from src.bootstrap.ioc.providers.infra.inbox_connection import InboxConnectionProvider
from src.bootstrap.ioc.providers.infra.inbox_outbox import (
    InboxOutboxProvider,
    QueueStorageProvider,
)
from src.bootstrap.ioc.providers.infra.message_broker import (
    ConsumerProvider,
    MessageBrokerProvider,
    OutboxProvider,
)
from src.bootstrap.ioc.providers.infra.metrics import MetricsProvider
from src.bootstrap.ioc.providers.infra.readers import ReadersProvider
from src.bootstrap.ioc.providers.infra.s3 import S3Provider
from src.bootstrap.ioc.providers.infra.sender import SignalSenderProvider
from src.bootstrap.ioc.providers.infra.taskiq import TaskiqProvider
from src.bootstrap.ioc.providers.infra.transactional_manager import (
    TransactionalManagerProvider,
)
from src.infra.exception import ConfigError


def create_container(
    *overrides: Provider,
    config: Config | None = None,
    process: Process | None = None,
) -> AsyncContainer:
    if process is not None:
        if config is not None:
            raise ConfigError("Specify either config or process")

        config = load_process_config(process)

    if process == "archive":
        return make_async_container(
            ConfigProvider(config),
            S3Provider(),
            ArchiveProvider(),
            *overrides,
        )

    if process == "archive_build":
        return make_async_container(
            ConfigProvider(config),
            DatabaseProvider(),
            InventoryProvider(),
            *overrides,
        )

    if process == "archive_cleanup":
        return make_async_container(
            ConfigProvider(config),
            InventoryCleanupProvider(),
            *overrides,
        )

    if process in ("consumer", "outbox"):
        return make_async_container(
            ConfigProvider(config),
            DatabaseProvider(),
            ConvertorsProvider(),
            DatabaseConvertorsProvider(),
            TransactionalManagerProvider(),
            QueueStorageProvider(),
            MessageBrokerProvider(outgoing=process == "outbox"),
            ConsumerProvider() if process == "consumer" else OutboxProvider(),
            *overrides,
        )

    if process == "exporter":
        return make_async_container(
            ConfigProvider(config),
            DatabaseProvider(),
            ExporterProvider(),
            *overrides,
        )

    command_providers = (
        (InboxConnectionProvider(), SignalSenderProvider())
        if process == "commands"
        else ()
    )

    return make_async_container(
        ConfigProvider(config),
        TaskiqProvider(),
        MetricsProvider(),
        DomainProvider(),
        CommandsProvider(),
        EventBusProvider(),
        ConvertorsProvider(),
        DatabaseProvider(),
        DatabaseConvertorsProvider(),
        TransactionalManagerProvider(),
        EventStoreProvider(),
        ReadersProvider(),
        QueueStorageProvider(),
        InboxOutboxProvider(),
        *command_providers,
        *overrides,
    )
