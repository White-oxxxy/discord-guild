from dishka import AsyncContainer, Provider, make_async_container

from src.bootstrap.config import Config
from src.bootstrap.ioc.providers.application.commands import CommandsProvider
from src.bootstrap.ioc.providers.config import ConfigProvider
from src.bootstrap.ioc.providers.infra.convertors import ConvertorsProvider
from src.bootstrap.ioc.providers.infra.database import DatabaseProvider
from src.bootstrap.ioc.providers.infra.db_convertors import DatabaseConvertorsProvider
from src.bootstrap.ioc.providers.infra.event_bus import EventBusProvider
from src.bootstrap.ioc.providers.infra.event_store import EventStoreProvider
from src.bootstrap.ioc.providers.infra.history import HistoryProvider
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxOutboxProvider
from src.bootstrap.ioc.providers.infra.readers import ReadersProvider
from src.bootstrap.ioc.providers.infra.transactional_manager import (
    TransactionalManagerProvider,
)


def create_container(
    *overrides: Provider,
    config: Config | None = None,
) -> AsyncContainer:
    return make_async_container(
        ConfigProvider(config),
        CommandsProvider(),
        EventBusProvider(),
        ConvertorsProvider(),
        DatabaseProvider(),
        DatabaseConvertorsProvider(),
        TransactionalManagerProvider(),
        EventStoreProvider(),
        HistoryProvider(),
        ReadersProvider(),
        InboxOutboxProvider(),
        *overrides,
    )
