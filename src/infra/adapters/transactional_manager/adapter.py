import logging
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import override

from sqlalchemy.exc import (
    IntegrityError,
    SQLAlchemyError,
)
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
    TransactionalManagerFlushException,
    TransactionalManagerIntegrityError,
)

logger = logging.getLogger(__name__)


@dataclass
class SQLAlchemyTransactionalManagerAdapter(TransactionalManager):
    _session: AsyncSession

    @override
    def transaction(
        self,
        *,
        nested: bool = False,
    ) -> AbstractAsyncContextManager[object]:
        if nested:
            return self._session.begin_nested()

        return self._session.begin()

    @override
    async def commit(self) -> None:
        with LogContext(operation="transaction.commit"):
            try:
                await self._session.commit()

            except SQLAlchemyError as err:
                logger.exception(
                    msg="Transactional manager: commit error",
                    extra={
                        "session_id": id(self._session),
                        "error_type": type(err).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                raise TransactionalManagerCommitException() from err

            logger.debug(
                msg="Transactional manager: commit done",
                extra={
                    "log_type": LogType.DEV,
                },
            )

    @override
    async def flush(self) -> None:
        with LogContext(operation="transaction.flush"):
            try:
                await self._session.flush()

            except IntegrityError as err:
                logger.exception(
                    msg="Transactional manager: flush error",
                    extra={
                        "session_id": id(self._session),
                        "error_type": type(err).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                raise TransactionalManagerIntegrityError() from err

            except SQLAlchemyError as err:
                logger.exception(
                    msg="Transactional manager: flush error",
                    extra={
                        "session_id": id(self._session),
                        "error_type": type(err).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                raise TransactionalManagerFlushException() from err

            else:
                logger.debug(
                    msg="Transactional manager: flush done",
                    extra={
                        "log_type": LogType.DEV,
                    },
                )
