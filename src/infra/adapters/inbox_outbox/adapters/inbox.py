import logging
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import override
from uuid import UUID

from sqlalchemy import (
    Result,
    Select,
    Update,
    func,
    or_,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import (
    DBAPIError,
    IntegrityError,
    SQLAlchemyError,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from src.domain.uuid7 import uuid7_native
from src.infra.adapters.inbox_outbox.adapters.barrier import (
    InboxBarrierGuard,
    InboxBarrierQuery,
)
from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    has_deferred_predecessor,
)
from src.infra.adapters.inbox_outbox.candidates.models import (
    InboxCandidate,
    InboxCandidateCursor,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxClaimTimeoutException,
    InboxMessageAlreadyExistException,
    InboxMessageConflictException,
    InboxMessageNotFoundException,
)
from src.infra.adapters.inbox_outbox.mappers import (
    InboxEventMapper,
)
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxMessage,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.candidate_reader import (
    CANDIDATE_BATCH_SIZE,
    InboxCandidateReader,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.subscriptions import InboxSubscriptionPolicy
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel

logger = logging.getLogger(__name__)


@dataclass
class SQLAlchemyInboxAdapter(Inbox):
    _session: AsyncSession
    _model_message_convertor: InboxMessageModelConvertor
    _events: InboxEventMapper
    _reader: InboxCandidateReader
    _selected: tuple[UUID, int, datetime] | None = field(default=None, init=False)

    @override
    async def add(
        self,
        event: BaseIntegrationEvent,
        *,
        subscription: InboxSubscription,
    ) -> None:
        await self._add(event, subscription, only_new=False)

    @override
    async def add_if_new(
        self,
        event: BaseIntegrationEvent,
        *,
        subscription: InboxSubscription,
    ) -> bool:
        return await self._add(event, subscription, only_new=True)

    async def _add(
        self,
        event: BaseIntegrationEvent,
        subscription: InboxSubscription,
        *,
        only_new: bool,
    ) -> bool:
        with event_log_context(
            event,
            operation="inbox.add",
            subscription=subscription.value,
        ):
            message: InboxMessage = self._events.to_message(
                event=event,
                subscription=subscription,
            )

            inserted = await self._store_message(message)

            if only_new and not inserted:
                return False

            for target in InboxSubscriptionPolicy.subscriptions(event, subscription):
                delivery = (
                    message
                    if target is subscription
                    else replace(message, id=uuid7_native(), subscription=target)
                )
                self._session.add(self._model_message_convertor.to_delivery(delivery))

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

            return True

    async def _store_message(self, message: InboxMessage) -> bool:
        row = InboxMessageModel
        values = self._model_message_convertor.to_values(message)
        statement = (
            insert(row)
            .values(values)
            .on_conflict_do_nothing(index_elements=[row.event_id])
            .returning(row.event_id)
        )

        if await self._session.scalar(statement) is not None:
            return True

        existing = select(row.event_id).filter_by(**values)

        if await self._session.scalar(existing) is None:
            raise InboxMessageConflictException(event_id=message.event_id)

        return False

    @override
    async def get_next_pending(
        self,
        *,
        subscription: InboxSubscription,
    ) -> BaseIntegrationEvent | None:
        first = await self.try_first(subscription=subscription)

        if not isinstance(first, InboxCandidate):
            return first

        cursor = None

        while True:
            page = await self._reader.read_page(
                subscription=subscription,
                blocked=first,
                cursor=cursor,
                size=CANDIDATE_BATCH_SIZE,
            )

            for _, candidate in page.heads:
                event = await self.claim(candidate)

                if event is not None:
                    return event

            if not page.heads or page.through is None:
                return None

            last = page.heads[-1][0]

            if last >= page.through:
                return None

            cursor = InboxCandidateCursor(after=last, through=page.through)

    @override
    async def try_first(
        self,
        *,
        subscription: InboxSubscription,
    ) -> BaseIntegrationEvent | InboxCandidate | None:
        self.reset_selection()
        row = InboxDeliveryModel
        statement = (
            select(row.id, row.source_context, row.aggregate_type, row.queue_key)
            .where(
                row.subscription == subscription,
                row.status.in_((MessageStatus.PENDING, MessageStatus.PROCESSING)),
            )
            .order_by(row.event_created_at, row.id)
            .limit(1)
        )
        first = (await self._session.execute(statement)).first()

        if first is None:
            return None

        self.first_candidate = InboxCandidate(
            subscription=subscription,
            source_context=first.source_context,
            aggregate_type=first.aggregate_type,
            queue_key=first.queue_key,
        )
        event = await self._claim_by_id(first.id, subscription)

        return event if event is not None else self.first_candidate

    @override
    async def claim(
        self, candidate: InboxCandidate, *, timeout_ms: int | None = None
    ) -> BaseIntegrationEvent | None:
        self.reset_selection()

        if timeout_ms is None:
            return await self._claim_candidate(candidate)

        previous = await self._session.execute(
            select(func.current_setting("statement_timeout"))
        )
        current = int(previous.scalar_one())
        change = current == 0 or current > timeout_ms

        if change:
            await self._set_statement_timeout(timeout_ms)

        try:
            event = await self._claim_candidate(candidate)
        except DBAPIError as error:
            if (
                not error.connection_invalidated
                and error.orig is not None
                and getattr(error.orig, "sqlstate", None) == "57014"
                and getattr(error.orig.__cause__, "message", None)
                == "query execution canceled due to statement timeout"
            ):
                raise InboxClaimTimeoutException() from error

            raise

        if change:
            await self._set_statement_timeout(current)

        return event

    async def _set_statement_timeout(self, timeout_ms: int) -> None:
        await self._session.execute(
            select(func.set_config("statement_timeout", f"{timeout_ms}ms", True))
        )

    async def _claim_candidate(
        self, candidate: InboxCandidate
    ) -> BaseIntegrationEvent | None:
        row = InboxDeliveryModel
        head = (
            select(row.id)
            .where(
                row.subscription == candidate.subscription,
                row.source_context == candidate.source_context,
                row.aggregate_type == candidate.aggregate_type,
                row.queue_key == candidate.queue_key,
                row.status.in_((MessageStatus.PENDING, MessageStatus.PROCESSING)),
            )
            .order_by(row.event_created_at, row.id)
            .limit(1)
        )

        identity = await self._session.scalar(head)

        if identity is None:
            return None

        return await self._claim_by_id(identity, candidate.subscription)

    async def _permitted_head(
        self, first: InboxDeliveryModel
    ) -> InboxDeliveryModel | None:
        row = InboxDeliveryModel
        allowed = InboxBarrierQuery.allowed(first.subscription).where(
            row.queue_key == first.queue_key,
            row.status.in_((MessageStatus.PENDING, MessageStatus.PROCESSING)),
        )
        head = allowed.order_by(row.event_created_at, row.id).limit(1)
        identity = await self._session.scalar(head)

        if identity is None:
            return None

        busy = aliased(row)
        processing = select(busy.id).where(
            busy.subscription == first.subscription,
            busy.source_context == first.source_context,
            busy.aggregate_type == first.aggregate_type,
            busy.queue_key == first.queue_key,
            busy.status == MessageStatus.PROCESSING,
        )
        claim = (
            select(row)
            .where(
                row.id == identity,
                row.status == MessageStatus.PENDING,
                ~processing.exists(),
                ~has_deferred_predecessor(),
            )
            .with_for_update(skip_locked=True)
        )

        return await self._session.scalar(claim)

    async def _guard_delivery(
        self, first: InboxDeliveryModel
    ) -> InboxDeliveryModel | None:
        delivery = first
        restricted = await InboxBarrierQuery.restricts(self._session, first.queue_key)

        if restricted:
            permitted = await self._permitted_head(first)

            if permitted is None:
                return None

            delivery = permitted

        guard = InboxBarrierGuard(_session=self._session)
        revision = await guard.acquire(delivery.queue_key)
        allowed = InboxBarrierQuery.allowed(delivery.subscription).where(
            InboxDeliveryModel.id == delivery.id
        )

        if await self._session.scalar(allowed) is None:
            return None

        await guard.advance(delivery.queue_key, revision)
        self.under_barrier = restricted

        return delivery

    async def _claim_by_id(
        self, identity: UUID, subscription: InboxSubscription
    ) -> BaseIntegrationEvent | None:
        row = InboxDeliveryModel
        statement = (
            select(row)
            .where(
                row.id == identity,
                row.subscription == subscription,
                row.status == MessageStatus.PENDING,
                or_(row.next_attempt_at.is_(None), row.next_attempt_at <= func.now()),
            )
            .with_for_update(skip_locked=True)
        )

        with LogContext(operation="inbox.claim", subscription=subscription.value):
            delivery = await self._session.scalar(statement)

            if delivery is not None and InboxBarrierQuery.applies(
                subscription, delivery.source_context, delivery.aggregate_type
            ):
                delivery = await self._guard_delivery(delivery)

            return await self._process_delivery(delivery)

    async def _process_delivery(
        self, delivery: InboxDeliveryModel | None
    ) -> BaseIntegrationEvent | None:
        if delivery is None:
            return None

        self._selected = (delivery.id, delivery.failure_count, delivery.updated_at)

        with event_log_context(delivery.message):
            logger.info(
                msg="Inbox: picked pending message",
                extra={
                    "event_id": delivery.event_id,
                    "log_type": LogType.DEV,
                },
            )

            delivery.status = MessageStatus.PROCESSING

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

            message: InboxMessage = self._model_message_convertor.from_delivery(
                delivery
            )

            event: BaseIntegrationEvent = self._events.to_event(message=message)

            return event

    @property
    @override
    def has_selection(self) -> bool:
        return self._selected is not None

    @override
    def reset_selection(self) -> None:
        self._selected = None
        self.first_candidate = None
        self.under_barrier = False

    async def _lock_delivery(self, identity: UUID) -> bool:
        delivery = InboxDeliveryModel
        statement = (
            select(delivery.id)
            .where(delivery.id == identity)
            .with_for_update(skip_locked=True)
        )

        return await self._session.scalar(statement) is not None

    @override
    async def defer_selected(
        self, *, delay_ms: int, error_code: str, count_failure: bool = True
    ) -> DeferralOutcome:
        if self._selected is None:
            return DeferralOutcome.STALE

        identity, failures, version = self._selected
        if not await self._lock_delivery(identity):
            return DeferralOutcome.SKIPPED

        failure_count = failures + 1 if count_failure else failures
        delivery = InboxDeliveryModel
        statement = (
            update(delivery)
            .where(
                delivery.id == identity,
                delivery.status == MessageStatus.PENDING,
                delivery.failure_count == failures,
                delivery.updated_at == version,
            )
            .values(
                failure_count=failure_count,
                next_attempt_at=func.now() + timedelta(milliseconds=delay_ms),
                last_error_code=error_code,
            )
            .returning(delivery.event_id)
            .execution_options(synchronize_session=False)
        )
        event_id = await self._session.scalar(statement)

        if event_id is None:
            return DeferralOutcome.STALE

        logger.debug(
            "Inbox delivery deferral awaiting commit",
            extra={
                "log_type": LogType.DEV,
                "event_id": event_id,
                "failure_count": failure_count,
                "error_type": error_code,
            },
        )

        return DeferralOutcome.SAVED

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
            update(InboxDeliveryModel)
            .where(
                InboxDeliveryModel.subscription == subscription,
                InboxDeliveryModel.event_id == event_id,
                InboxDeliveryModel.status == MessageStatus.PROCESSING,
            )
            .values(
                status=status,
                retry_key=retry_key,
                next_attempt_at=None,
                last_error_code=None,
                processed_at=func.now() if status == MessageStatus.PROCESSED else None,
            )
            .returning(InboxDeliveryModel.id)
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
        inbox = InboxDeliveryModel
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
            update(InboxDeliveryModel)
            .where(
                InboxDeliveryModel.event_id == event_id,
                InboxDeliveryModel.subscription == subscription,
                InboxDeliveryModel.status == MessageStatus.FAILED,
            )
            .values(status=MessageStatus.PENDING, processed_at=None, retry_key=None)
            .returning(InboxDeliveryModel.id)
        )

        return await self._session.scalar(statement) is not None

    @override
    async def to_processed(
        self,
        *,
        subscription: InboxSubscription,
    ) -> list[BaseIntegrationEvent]:
        blocked = aliased(InboxDeliveryModel)
        deferred = select(blocked.id).where(
            blocked.subscription == subscription,
            blocked.source_context == InboxDeliveryModel.source_context,
            blocked.aggregate_type == InboxDeliveryModel.aggregate_type,
            blocked.queue_key == InboxDeliveryModel.queue_key,
            or_(
                blocked.status == MessageStatus.PROCESSING,
                (blocked.status == MessageStatus.PENDING)
                & (blocked.next_attempt_at > func.now()),
            ),
        )

        directory = InboxBarrierQuery.directory()
        allowed = InboxBarrierQuery.allowed(subscription)

        stmt: Select[InboxDeliveryModel] = (
            select(InboxDeliveryModel)
            .where(
                InboxDeliveryModel.subscription == subscription,
                InboxDeliveryModel.status == MessageStatus.PENDING,
                ~deferred.exists(),
                or_(~directory, InboxDeliveryModel.id.in_(allowed)),
            )
            .with_for_update(skip_locked=True)
        )

        with LogContext(
            operation="inbox.to_processed",
            subscription=subscription.value,
        ):
            result: Result[InboxDeliveryModel] = await self._session.execute(
                statement=stmt
            )

            deliveries: list[InboxDeliveryModel] = list(result.scalars().all())

            if len(deliveries) == 0:
                logger.debug(
                    msg="Inbox: no pending messages to process",
                    extra={
                        "log_type": LogType.DEV,
                    },
                )

                return []

            guard = InboxBarrierGuard(_session=self._session)
            guilds = {
                delivery.queue_key
                for delivery in deliveries
                if InboxBarrierQuery.applies(
                    subscription, delivery.source_context, delivery.aggregate_type
                )
            }

            for guild in sorted(guilds):
                revision = await guard.acquire(guild)
                await guard.advance(guild, revision)

            with LogContext(batch_size=len(deliveries)):
                logger.info(
                    msg="Inbox: picked pending messages",
                    extra={
                        "batch_size": len(deliveries),
                        "log_type": LogType.DEV,
                    },
                )

                for delivery in deliveries:
                    delivery.status = MessageStatus.PROCESSING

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

                for delivery in deliveries:
                    with event_log_context(delivery.message):
                        inbox_message: InboxMessage = (
                            self._model_message_convertor.from_delivery(delivery)
                        )

                        event: BaseIntegrationEvent = self._events.to_event(
                            message=inbox_message
                        )

                        events.append(event)

                return events
