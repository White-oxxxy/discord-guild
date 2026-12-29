import logging
from dataclasses import dataclass
from typing import override
from uuid import UUID

from sqlalchemy import (
    Result,
    Select,
    Update,
    func,
    select,
    update,
)
from sqlalchemy.exc import (
    IntegrityError,
    SQLAlchemyError,
)
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.base import DomainEvent
from src.infra.adapters.inbox_outbox.adapters.pending import next_pending
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxBatchIntegrityException,
    OutboxMessageAlreadyExistException,
    OutboxMessageNotFoundException,
)
from src.infra.adapters.inbox_outbox.mappers import (
    OutboxEventMapper,
)
from src.infra.adapters.inbox_outbox.message import (
    MessageStatus,
    OutboxMessage,
)
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.inbox_outbox.writing.writer import OutboxBatchWriter
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.db.convertors.outbox import OutboxMessageModelConvertor
from src.infra.db.models.outbox import OutboxMessageModel

logger = logging.getLogger(__name__)


@dataclass
class SQLAlchemyOutboxAdapter(Outbox):
    _session: AsyncSession
    _model_message_convertor: OutboxMessageModelConvertor
    _events: OutboxEventMapper
    _writer: OutboxBatchWriter | None

    async def _write(self, events: tuple[BaseIntegrationEvent, ...]) -> None:
        if not events:
            return

        if self._writer is not None:
            await self._writer.write(self._session, events)
            return

        models = [
            self._model_message_convertor.to_orm(message=self._events.to_message(event))
            for event in events
        ]
        self._session.add_all(models)
        await self._session.flush()

    @override
    async def add(self, event: DomainEvent | BaseIntegrationEvent) -> None:
        with event_log_context(event, operation="outbox.add"):
            outgoing = self._events.to_integration_event(event)

            try:
                await self._write((outgoing,))

            except IntegrityError as err:
                logger.exception(
                    msg="Outbox: integrity error while adding message!",
                    extra={
                        "event_id": outgoing.event_id,
                        "error_type": type(err).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                cause = err.orig.__cause__ if err.orig is not None else None
                if getattr(cause, "constraint_name", None) != "outbox_event_id_key":
                    raise OutboxBatchIntegrityException() from err

                raise OutboxMessageAlreadyExistException(
                    event_id=outgoing.event_id
                ) from err

    @override
    async def add_many(self, events: tuple[BaseIntegrationEvent, ...]) -> None:
        with LogContext(operation="outbox.add_many", event_count=len(events)):
            try:
                await self._write(events)

            except IntegrityError as err:
                logger.exception(
                    msg="Outbox: failed to add batch",
                    extra={"error_type": type(err).__name__, "log_type": LogType.DEV},
                )
                raise OutboxBatchIntegrityException() from err

            logger.debug(
                msg="Outbox: added batch",
                extra={"event_count": len(events), "log_type": LogType.DEV},
            )

    @override
    async def get_next_pending(
        self, *, excluded_types: tuple[str, ...] = ()
    ) -> BaseIntegrationEvent | None:
        with LogContext(operation="outbox.get_next_pending"):
            message_orm = await next_pending(
                self._session, OutboxMessageModel, excluded_types=excluded_types
            )

            if message_orm is None:
                logger.debug(
                    msg="Outbox: no pending messages",
                    extra={
                        "log_type": LogType.DEV,
                    },
                )

                return None

            with event_log_context(message_orm):
                logger.info(
                    msg="Outbox: picked pending message",
                    extra={
                        "event_id": message_orm.event_id,
                        "log_type": LogType.DEV,
                    },
                )

                message_orm.status = MessageStatus.PROCESSING

                try:
                    await self._session.flush()

                except SQLAlchemyError as err:
                    logger.exception(
                        msg="Outbox: flush error while changing status to PROCESSING",
                        extra={
                            "error_type": type(err).__name__,
                            "log_type": LogType.DEV,
                        },
                    )

                    raise

                message: OutboxMessage = self._model_message_convertor.from_orm(
                    model=message_orm
                )

                event: BaseIntegrationEvent = self._events.to_event(message=message)

                return event

    @override
    async def mark_as_published(self, event_id: UUID) -> None:
        stmt: Update = (
            update(OutboxMessageModel)
            .where(
                OutboxMessageModel.event_id == event_id,
                OutboxMessageModel.status == MessageStatus.PROCESSING,
            )
            .values(status=MessageStatus.PUBLISHED, published_at=func.now())
            .execution_options(synchronize_session="fetch")
            .returning(OutboxMessageModel)
        )

        with LogContext(operation="outbox.mark_as_published", event_id=event_id):
            result: Result[OutboxMessageModel] = await self._session.execute(
                statement=stmt
            )

            message_orm: OutboxMessageModel | None = result.scalar_one_or_none()

            if message_orm is None:
                logger.warning(
                    msg="Outbox: message not found to mark as PUBLISHED",
                    extra={
                        "event_id": event_id,
                        "log_type": LogType.DEV,
                    },
                )

                raise OutboxMessageNotFoundException(event_id=event_id)

            try:
                await self._session.flush()

            except SQLAlchemyError as err:
                logger.exception(
                    msg="Outbox: flush error while changing status to PUBLISHED",
                    extra={
                        "error_type": type(err).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                raise

            else:
                logger.info(
                    msg="Outbox: message marked as PUBLISHED",
                    extra={
                        "event_id": event_id,
                        "log_type": LogType.DEV,
                    },
                )

    @override
    async def mark_as_failed(self, event_id: UUID) -> None:
        stmt: Update = (
            update(OutboxMessageModel)
            .where(
                OutboxMessageModel.event_id == event_id,
                OutboxMessageModel.status == MessageStatus.PROCESSING,
            )
            .values(status=MessageStatus.FAILED)
            .execution_options(synchronize_session="fetch")
            .returning(OutboxMessageModel)
        )

        with LogContext(operation="outbox.mark_as_failed", event_id=event_id):
            result: Result[OutboxMessageModel] = await self._session.execute(
                statement=stmt
            )

            message_orm: OutboxMessageModel | None = result.scalar_one_or_none()

            if message_orm is None:
                logger.warning(
                    msg="Outbox: message not found to mark as FAILED",
                    extra={
                        "event_id": event_id,
                        "log_type": LogType.DEV,
                    },
                )

                raise OutboxMessageNotFoundException(event_id=event_id)

            try:
                await self._session.flush()

            except SQLAlchemyError as err:
                logger.exception(
                    msg="Outbox: flush error while changing status to FAILED",
                    extra={
                        "error_type": type(err).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                raise

            else:
                logger.info(
                    msg="Outbox: message marked as FAILED",
                    extra={
                        "event_id": event_id,
                        "log_type": LogType.DEV,
                    },
                )

    @override
    async def to_publish(self) -> list[BaseIntegrationEvent]:
        stmt: Select[OutboxMessageModel] = (
            select(OutboxMessageModel)
            .where(OutboxMessageModel.status == MessageStatus.PENDING)
            .with_for_update(skip_locked=True)
        )

        with LogContext(operation="outbox.to_publish"):
            result: Result[OutboxMessageModel] = await self._session.execute(
                statement=stmt
            )

            message_orms: list[OutboxMessageModel] = list(result.scalars().all())

            if len(message_orms) == 0:
                logger.debug(
                    msg="Outbox: no pending messages to process",
                    extra={
                        "log_type": LogType.DEV,
                    },
                )

                return []

            with LogContext(batch_size=len(message_orms)):
                logger.info(
                    msg="Outbox: picked pending messages",
                    extra={
                        "batch_size": len(message_orms),
                        "log_type": LogType.DEV,
                    },
                )

                for message_orm in message_orms:
                    message_orm.status = MessageStatus.PROCESSING

                try:
                    await self._session.flush()

                except SQLAlchemyError as err:
                    logger.exception(
                        msg="Outbox: flush error while bulk changing status to PROCESSING!",
                        extra={
                            "session_id": id(self._session),
                            "error_type": type(err).__name__,
                            "log_type": LogType.DEV,
                        },
                    )

                    raise

                events: list[BaseIntegrationEvent] = []

                for message_orm in message_orms:
                    with event_log_context(message_orm):
                        outbox_message: OutboxMessage = (
                            self._model_message_convertor.from_orm(model=message_orm)
                        )

                        event: BaseIntegrationEvent = self._events.to_event(
                            message=outbox_message
                        )

                        events.append(event)

                return events
