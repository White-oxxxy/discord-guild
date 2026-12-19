from dishka import Provider, Scope, provide

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.transactional_manager.adapter import (
    SQLAlchemyTransactionalManagerAdapter,
)


class TransactionalManagerProvider(Provider):
    transactional_manager = provide(
        SQLAlchemyTransactionalManagerAdapter,
        provides=TransactionalManager,
        scope=Scope.REQUEST,
    )
