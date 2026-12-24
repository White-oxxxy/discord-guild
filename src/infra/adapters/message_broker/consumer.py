from dataclasses import dataclass

from confluent_kafka import Message

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageAlreadyExistException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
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
    _inbox: Inbox
    _manager: TransactionalManager
    _retry: TransactionRetry

    async def consume(self, record: Message) -> None:
        event = await self._decoder.decode(record)

        try:
            await self._retry.run(lambda: self._store(event))
        except InboxMessageAlreadyExistException:
            return

    async def _store(self, event: BaseIntegrationEvent) -> None:
        async with self._manager.transaction():
            await self._inbox.add(event, subscription=InboxSubscription.COMMAND)
