from dishka import Provider, Scope, from_context, provide
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.db.session import WriteSession


def inbox_settings() -> InboxSettings:
    return InboxSettings(
        idle_interval_ms=50, error_interval_ms=200, shutdown_timeout_seconds=5
    )


class SessionContextProvider(Provider):
    session = from_context(AsyncSession, scope=Scope.REQUEST, override=True)

    @provide(scope=Scope.REQUEST, override=True)
    def write_session(self, session: AsyncSession) -> WriteSession:
        assert isinstance(session, WriteSession)
        return session

    @provide(scope=Scope.APP, override=True)
    def settings(self) -> InboxSettings:
        return inbox_settings()


def engine_provider(engine: AsyncEngine) -> Provider:
    provider = Provider(scope=Scope.APP)
    provider.provide(inbox_settings, override=True)
    provider.provide(lambda: engine, provides=AsyncEngine, override=True)

    return provider
