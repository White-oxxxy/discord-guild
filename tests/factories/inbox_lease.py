from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Self, override
from uuid import UUID

from sqlalchemy import func, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import (
    CandidateScan,
    InboxPollResult,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
)
from src.infra.adapters.transactional_manager.retry import is_serialization_conflict
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.inbox_search import SplitSearchProcessor

phase: ContextVar[str] = ContextVar("phase", default="search")


@dataclass(
    kw_only=True,
)
class DirectLeaseInbox(SQLAlchemyInboxAdapter):
    selective: bool = False
    reserve: bool = field(default=False, init=False)

    @override
    async def _process_delivery(
        self, delivery: InboxDeliveryModel | None
    ) -> BaseIntegrationEvent | None:
        if delivery is None:
            return None

        self.reserve = not self.selective or delivery.last_error_code == "query_timeout"

        if not self.reserve:
            return await super()._process_delivery(delivery)

        self._selected = (delivery.id, delivery.failure_count, delivery.updated_at)
        message = self._model_message_convertor.from_delivery(delivery)

        return self._events.to_event(message=message)


@dataclass(
    kw_only=True,
)
class LeaseProcessor(SplitSearchProcessor):
    session: AsyncSession
    split: bool = False
    _reservation: tuple[BaseIntegrationEvent, UUID, datetime] | None = field(
        default=None, init=False
    )

    @classmethod
    def from_processor(
        cls,
        processor: InboxProcessor,
        session: AsyncSession,
        *,
        direct: bool,
        split: bool = False,
        selective: bool = False,
    ) -> Self:
        adapter = processor._inbox

        if direct:
            assert isinstance(adapter, SQLAlchemyInboxAdapter)
            adapter = DirectLeaseInbox(
                adapter._session,
                adapter._model_message_convertor,
                adapter._events,
                adapter._reader,
                selective=selective,
            )

        return cls(
            adapter,
            processor._transactional_manager,
            processor._handle,
            processor._reader,
            selector=processor.selector,
            subscription=processor.subscription,
            _retry=processor._retry,
            session=session,
            split=split,
        )

    @override
    async def _process_event(self, event: BaseIntegrationEvent) -> MessageStatus:
        if isinstance(self._inbox, DirectLeaseInbox) and not self._inbox.reserve:
            return await super()._process_event(event)

        phase.set("reserve")
        row = InboxDeliveryModel
        direct = isinstance(self._inbox, DirectLeaseInbox)
        expected = MessageStatus.PENDING if direct else MessageStatus.PROCESSING
        statement = (
            update(row)
            .where(
                row.event_id == event.event_id,
                row.subscription == self.subscription,
                row.status == expected,
            )
            .values(
                next_attempt_at=func.statement_timestamp() + timedelta(seconds=30),
            )
            .returning(row.id, row.updated_at)
        )

        if not direct:
            statement = statement.values(status=MessageStatus.PENDING)

        identity, version = (await self.session.execute(statement)).one()
        self._reservation = event, identity, version

        return MessageStatus.PROCESSED

    @override
    async def process_next(self) -> InboxPollResult:
        try:
            return await super().process_next()

        except (DBAPIError, TransactionalManagerCommitException) as error:
            if self._reservation is not None and is_serialization_conflict(error):
                await self._retry.run(self._release)

            raise

        finally:
            self._reservation = None

    @override
    async def _process_next(self, scan: CandidateScan) -> InboxPollResult:
        if self._reservation is None:
            phase.set("search")

            try:
                status = await super()._process_next(scan)
            except BaseException:
                self._reservation = None
                raise

            if self._reservation is None:
                return status

        return await self._resume()

    async def _release(self) -> bool:
        phase.set("release")
        assert self._reservation is not None
        _, identity, version = self._reservation
        row = InboxDeliveryModel

        async with self.session.begin():
            statement = (
                update(row)
                .where(
                    row.id == identity,
                    row.status == MessageStatus.PENDING,
                    row.updated_at == version,
                    row.next_attempt_at > func.statement_timestamp(),
                )
                .values(next_attempt_at=None)
                .returning(row.id)
            )
            return await self.session.scalar(statement) == identity

    async def _resume(self) -> MessageStatus:
        phase.set("resume")
        assert self._reservation is not None
        event, identity, version = self._reservation
        assert isinstance(self._inbox, SQLAlchemyInboxAdapter)
        assert self._inbox._selected is not None
        self._inbox._selected = identity, self._inbox._selected[1], version

        row = InboxDeliveryModel

        async with self.session.begin():
            statement = (
                update(row)
                .where(
                    row.id == identity,
                    row.status == MessageStatus.PENDING,
                    row.updated_at == version,
                    row.next_attempt_at > func.statement_timestamp(),
                )
                .values(status=MessageStatus.PROCESSING)
                .returning(row.id)
            )
            if await self.session.scalar(statement) is None:
                return MessageStatus.PENDING

            phase.set("handle")
            return await super()._process_event(event)
