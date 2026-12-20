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

from src.infra.adapters.inbox_outbox.adapters.pending import next_pending
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageAlreadyExistException,
    InboxMessageNotFoundException,
)
from src.infra.adapters.inbox_outbox.mappers import (
    InboxEventMapper,
)
from src.infra.adapters.inbox_outbox.message import (
    InboxMessage,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.models.inbox import InboxMessageModel

logger = logging.getLogger(__name__)


@dataclass
class SQLAlchemyInboxAdapter(Inbox):
    _session: AsyncSession
    _model_message_convertor: InboxMessageModelConvertor
    _events: InboxEventMapper

    @override
    async def add(
        self,
        event: BaseIntegrationEvent,
        *,
        subscription: InboxSubscription,
    ) -> None:
        with event_log_context(
            event,
            operation="inbox.add",
            subscription=subscription.value,
        ):
            message: InboxMessage = self._events.to_message(
                event=event,
                subscription=subscription,
            )

            message_orm: InboxMessageModel = self._model_message_convertor.to_orm(
                message=message
            )

            self._session.add(message_orm)

            try:
                await self._session.flush()

            except IntegrityError as err:
                cause = err.orig.__cause__ if err.orig is not None else None

                if (
                    getattr(cause, "constraint_name", None)
                    != "uq_inbox_subscription_event"
                ):
                    raise

                logger.debug(
                    msg="Inbox: duplicate event in subscription",
                    extra={
                        "event_id": event.event_id,
                        "log_type": LogType.DEV,
                    },
                )

                raise InboxMessageAlreadyExistException(
                    event_id=event.event_id
                ) from err

    @override
    async def get_next_pending(
        self,
        *,
        subscription: InboxSubscription,
    ) -> BaseIntegrationEvent | None:
        with LogContext(
            operation="inbox.get_next_pending",
            subscription=subscription.value,
        ):
            message_orm = await next_pending(
                self._session,
                InboxMessageModel,
                InboxMessageModel.subscription == subscription,
            )

            if message_orm is None:
                logger.debug(
                    msg="Inbox: no pending messages",
                    extra={
                        "log_type": LogType.DEV,
                    },
                )

                return None

            with event_log_context(message_orm):
                logger.info(
                    msg="Inbox: picked pending message",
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
                        msg="Inbox: flush error while changing status to PROCESSING",
                        extra={
                            "error_type": type(err).__name__,
                            "log_type": LogType.DEV,
                        },
                    )

                    raise

                message: InboxMessage = self._model_message_convertor.from_orm(
                    model=message_orm
                )

                event: BaseIntegrationEvent = self._events.to_event(message=message)

                return event

    @override
    async def mark_as_processed(
        self,
        event_id: UUID,
        *,
        subscription: InboxSubscription,
    ) -> None:
        await self._finish(event_id, subscription, MessageStatus.PROCESSED)

    @override
    async def mark_as_failed(
        self,
        event_id: UUID,
        *,
        subscription: InboxSubscription,
        retry_key: str | None = None,
    ) -> None:
        await self._finish(event_id, subscription, MessageStatus.FAILED, retry_key)

    async def _finish(
        self,
        event_id: UUID,
        subscription: InboxSubscription,
        status: MessageStatus,
        retry_key: str | None = None,
    ) -> None:
        stmt: Update = (
            update(InboxMessageModel)
            .where(
                InboxMessageModel.subscription == subscription,
                InboxMessageModel.event_id == event_id,
                InboxMessageModel.status == MessageStatus.PROCESSING,
            )
            .values(
                status=status,
                retry_key=retry_key,
                processed_at=func.now() if status == MessageStatus.PROCESSED else None,
            )
            .returning(InboxMessageModel.id)
        )

        with LogContext(
            operation=f"inbox.mark_as_{status.value.lower()}",
            event_id=event_id,
            subscription=subscription.value,
        ):
            try:
                message_id = await self._session.scalar(stmt)

            except SQLAlchemyError as err:
                logger.exception(
                    msg=f"Inbox: error while changing status to {status.value}",
                    extra={
                        "error_type": type(err).__name__,
                        "log_type": LogType.DEV,
                    },
                )

                raise

            if message_id is None:
                logger.warning(
                    msg=f"Inbox: message not found to mark as {status.value}",
                    extra={
                        "event_id": event_id,
                        "log_type": LogType.DEV,
                    },
                )

                raise InboxMessageNotFoundException(event_id=event_id)

            logger.info(
                msg=f"Inbox: message marked as {status.value}",
                extra={
                    "event_id": event_id,
                    "log_type": LogType.DEV,
                },
            )

    @override
    async def requeue_waiting(
        self,
        retry_key: str,
        *,
        subscription: InboxSubscription,
    ) -> bool:
        inbox = InboxMessageModel
        candidates = await self._session.scalars(
            select(inbox.event_id)
            .where(
                inbox.subscription == subscription,
                inbox.retry_key == retry_key,
                inbox.status == MessageStatus.FAILED,
            )
            .limit(2)
        )
        events = candidates.all()

        if len(events) != 1:
            return False

        return await self.requeue_failed(events[0], subscription=subscription)

    @override
    async def requeue_failed(
        self,
        event_id: UUID,
        *,
        subscription: InboxSubscription,
    ) -> bool:
        statement = (
            update(InboxMessageModel)
            .where(
                InboxMessageModel.event_id == event_id,
                InboxMessageModel.subscription == subscription,
                InboxMessageModel.status == MessageStatus.FAILED,
            )
            .values(status=MessageStatus.PENDING, processed_at=None, retry_key=None)
            .returning(InboxMessageModel.id)
        )

        return await self._session.scalar(statement) is not None

    @override
    async def to_processed(
        self,
        *,
        subscription: InboxSubscription,
    ) -> list[BaseIntegrationEvent]:
        stmt: Select[InboxMessageModel] = (
            select(InboxMessageModel)
            .where(
                InboxMessageModel.subscription == subscription,
                InboxMessageModel.status == MessageStatus.PENDING,
            )
            .with_for_update(skip_locked=True)
        )

        with LogContext(
            operation="inbox.to_processed",
            subscription=subscription.value,
        ):
            result: Result[InboxMessageModel] = await self._session.execute(
                statement=stmt
            )

            message_orms: list[InboxMessageModel] = list(result.scalars().all())

            if len(message_orms) == 0:
                logger.debug(
                    msg="Inbox: no pending messages to process",
                    extra={
                        "log_type": LogType.DEV,
                    },
                )

                return []

            with LogContext(batch_size=len(message_orms)):
                logger.info(
                    msg="Inbox: picked pending messages",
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
                        msg="Inbox: flush error while bulk changing status to PROCESSING",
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
                        inbox_message: InboxMessage = (
                            self._model_message_convertor.from_orm(model=message_orm)
                        )

                        event: BaseIntegrationEvent = self._events.to_event(
                            message=inbox_message
                        )

                        events.append(event)

                return events
