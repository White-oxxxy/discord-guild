import logging
from collections.abc import (
    Awaitable,
    Callable,
)
from dataclasses import dataclass, field

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry

logger = logging.getLogger(__name__)


@dataclass
class InboxProcessor:
    _inbox: Inbox
    _transactional_manager: TransactionalManager
    _handle: Callable[[BaseIntegrationEvent], Awaitable[None]]
    subscription: InboxSubscription = field(kw_only=True)
    _retry: TransactionRetry = field(default_factory=TransactionRetry, kw_only=True)

    async def process_next(self) -> MessageStatus | None:
        return await self._retry.run(self._process_next)

    async def _process_next(self) -> MessageStatus | None:
        async with self._transactional_manager.transaction():
            event = await self._inbox.get_next_pending(subscription=self.subscription)

            if event is None:
                return None

            with event_log_context(event, subscription=self.subscription.value):
                try:
                    async with self._transactional_manager.transaction(nested=True):
                        await self._handle(event)

                except InboxMessageRejectedException as err:
                    if err.event_id != event.event_id:
                        raise

                    logger.warning(
                        msg="Inbox processor: event rejected by handler",
                        extra={
                            "event_id": event.event_id,
                            "event_name": event.event_type,
                            "log_type": LogType.DEV,
                        },
                    )

                    await self._inbox.mark_as_failed(
                        event_id=event.event_id,
                        retry_key=err.retry_key,
                        subscription=self.subscription,
                    )

                    return MessageStatus.FAILED

                await self._inbox.mark_as_processed(
                    event_id=event.event_id,
                    subscription=self.subscription,
                )

        return MessageStatus.PROCESSED


@dataclass
class EvidenceInboxProcessor(InboxProcessor):
    subscription: InboxSubscription = field(
        default=InboxSubscription.EVIDENCE, init=False
    )
