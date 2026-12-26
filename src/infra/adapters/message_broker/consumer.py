from dataclasses import dataclass
from functools import partial

from confluent_kafka import Message

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageAlreadyExistException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.intake import QuarantineIntake
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.transactional_manager.retry import TransactionRetry


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CollectorConsumer:
    _decoder: CollectorRecordDecoder
    _intake: QuarantineIntake
    _inbox: Inbox
    _manager: TransactionalManager
    _retry: TransactionRetry

    async def consume(self, record: Message, *, generation: int | None = None) -> None:
        source = None

        if generation is not None:
            source = self._intake.capture(record, generation)
            existing = await self._intake.lookup(source)

            if existing is not None:
                event = await self._decoder.decode(record)
                await self._intake.confirm(source, generation, event, expected=existing)
                return

        event = None

        try:
            event = await self._decoder.decode(record)
            stored = await self._retry.run(partial(self._store, event))

            if not stored and generation is not None and source is not None:
                await self._intake.confirm(source, generation, event)

        except Exception as error:
            if generation is not None and source is not None:
                await self._intake.register(source, generation, error, event)

            raise

    async def _store(self, event: BaseIntegrationEvent) -> bool:
        try:
            async with self._manager.transaction():
                await self._inbox.add(event, subscription=InboxSubscription.COMMAND)

        except InboxMessageAlreadyExistException as error:
            if error.event_id != event.event_id:
                raise

            return False

        return True
