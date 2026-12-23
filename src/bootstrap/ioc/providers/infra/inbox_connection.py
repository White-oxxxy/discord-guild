from dishka import Provider, Scope, decorate, provide
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.connection import InboxConnectionInitializer


class InboxConnectionProvider(Provider):
    initializer = provide(InboxConnectionInitializer, scope=Scope.APP)

    @decorate
    def commands_engine(
        self,
        engine: AsyncEngine,
        initializer: InboxConnectionInitializer,
    ) -> AsyncEngine:
        event.listen(engine.sync_engine, "connect", initializer.connect)

        return engine
