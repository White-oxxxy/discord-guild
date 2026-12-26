from dataclasses import dataclass
from typing import Any

from sqlalchemy import URL, event
from sqlalchemy.engine import Dialect
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    async_sessionmaker,
    create_async_engine,
)

from src.infra.db.exception import DatabaseConnectionTimeoutException
from src.infra.db.session import ReadSession, WriteSession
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
        settings = self._settings

        engine = create_async_engine(
            url if url is not None else self.create_url(),
            pool_size=settings.pool_size,
            max_overflow=settings.max_overflow,
            pool_timeout=settings.pool_timeout_seconds,
            pool_pre_ping=settings.pool_pre_ping,
            hide_parameters=settings.hide_parameters,
            connect_args={
                "timeout": settings.connect_timeout_seconds,
                "command_timeout": settings.command_timeout_seconds,
            },
        )

        event.listen(engine.sync_engine, "do_connect", self._connect)
        return engine

    @staticmethod
    def _connect(
        dialect: Dialect, _record: object, args: list[Any], params: dict[str, Any]
    ) -> object:
        try:
            return dialect.connect(*args, **params)
        except TimeoutError as error:
            raise DatabaseConnectionTimeoutException() from error


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CockroachSessionFactory:
    _settings: CockroachSettings

    def create_write_sessionmaker(
        self,
        engine: AsyncEngine,
    ) -> async_sessionmaker[WriteSession]:
        return async_sessionmaker(
            engine,
            class_=WriteSession,
            expire_on_commit=self._settings.expire_on_commit,
        )

    def create_read_sessionmaker(
        self,
        engine: AsyncEngine,
    ) -> async_sessionmaker[ReadSession]:
        return self._read_sessions(engine, self._settings.read_isolation_level)

    def create_inbox_page_sessionmaker(
        self, engine: AsyncEngine
    ) -> async_sessionmaker[ReadSession]:
        return self._read_sessions(engine, self._settings.inbox_page_isolation_level)

    def _read_sessions(
        self, engine: AsyncEngine, isolation: str
    ) -> async_sessionmaker[ReadSession]:
        return async_sessionmaker(
            engine.execution_options(
                isolation_level=isolation,
                postgresql_readonly=True,
            ),
            class_=ReadSession,
            autoflush=False,
            expire_on_commit=self._settings.expire_on_commit,
        )
