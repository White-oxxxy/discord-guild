from dataclasses import dataclass

from asyncpg import Connection
from sqlalchemy.engine import AdaptedConnection

from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.db.exception import DatabaseConnectionTimeoutException


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxConnectionInitializer:
    _settings: InboxSettings

    def connect(self, dbapi: AdaptedConnection, _record: object) -> None:
        dbapi.run_async(self.initialize)

    async def initialize(self, connection: Connection) -> None:
        try:
            await connection.fetchval(
                "SELECT $1::inbox_message_status, $2::outbox_message_status",
                MessageStatus.PENDING.value,
                MessageStatus.PENDING.value,
                timeout=self._settings.connection_setup_timeout_seconds,
            )
        except BaseException as error:
            connection.terminate()

            if isinstance(error, TimeoutError):
                raise DatabaseConnectionTimeoutException() from error

            raise
