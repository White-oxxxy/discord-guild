from dishka import Provider, Scope, provide

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.transactional_manager.adapter import (
    SQLAlchemyTransactionalManagerAdapter,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.settings import CockroachSettings


class TransactionalManagerProvider(Provider):
    @provide(scope=Scope.APP)
    def retry(self, settings: CockroachSettings) -> TransactionRetry:
        return TransactionRetry(settings.retry)

    transactional_manager = provide(
        SQLAlchemyTransactionalManagerAdapter,
        provides=TransactionalManager,
        scope=Scope.REQUEST,
    )
