from dataclasses import dataclass

from sqlalchemy import URL
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from src.infra.db.settings import CockroachSettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CockroachEngineFactory:
    _settings: CockroachSettings

    def create_url(self) -> URL:
        settings = self._settings

        return URL.create(
            "cockroachdb+asyncpg",
            host=settings.host,
            port=settings.port,
            database=settings.database,
            username=settings.user,
            password=settings.password,
        )

    def create(self, *, url: URL | None = None) -> AsyncEngine:
        return create_async_engine(
            url if url is not None else self.create_url(),
            pool_pre_ping=self._settings.pool_pre_ping,
            hide_parameters=self._settings.hide_parameters,
        )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CockroachSessionFactory:
    _settings: CockroachSettings

    def create_sessionmaker(
        self,
        engine: AsyncEngine,
    ) -> async_sessionmaker[AsyncSession]:
        return async_sessionmaker(
            engine,
            expire_on_commit=self._settings.expire_on_commit,
        )
