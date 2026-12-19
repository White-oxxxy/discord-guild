from dishka import AsyncContainer, Provider, make_async_container

from src.bootstrap.config import Config
from src.bootstrap.ioc.providers.config import ConfigProvider
from src.bootstrap.ioc.providers.infra.database import DatabaseProvider
from src.bootstrap.ioc.providers.infra.transactional_manager import (
    TransactionalManagerProvider,
)


def create_container(
    *overrides: Provider,
    config: Config | None = None,
) -> AsyncContainer:
    return make_async_container(
        ConfigProvider(config),
        DatabaseProvider(),
        TransactionalManagerProvider(),
        *overrides,
    )
