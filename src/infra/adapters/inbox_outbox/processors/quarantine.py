import logging
from dataclasses import dataclass
from datetime import timedelta
from functools import partial

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageAlreadyExistException,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineTransitionException,
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    QuarantineEntry,
    QuarantineStatus,
)
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.quarantine import QuarantineRetryPolicy
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.transactional_manager.retry import TransactionRetry

logger = logging.getLogger(__name__)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineProcessor:
    _records: KafkaRecordCodec
    _decoder: CollectorRecordDecoder
    _policy: QuarantineRetryPolicy
    _quarantine: Quarantine
    _inbox: Inbox
    _transactional_manager: TransactionalManager
    _retry: TransactionRetry

    async def process(self, entry: QuarantineEntry) -> None:
        if entry.status is not QuarantineStatus.WAITING:
            raise InvalidQuarantineTransitionException()

        context = {
            "log_type": LogType.DEV,
            "quarantine_id": entry.id,
            "attempt": entry.attempts + 1,
        }

        try:
            status = await self._attempt(entry)

        except StaleQuarantineEntryException:
            logger.debug("Quarantine decision changed", extra=context)
            return

        if status is QuarantineStatus.ADMITTED:
            logger.info("Quarantined event admitted to Inbox", extra=context)

    async def _attempt(self, entry: QuarantineEntry) -> QuarantineStatus:
        try:
            message = self._records.decode(entry.record)
            event = await self._decoder.decode(message)
            await self._retry.run(partial(self._admit, entry, event))

        except Exception as error:
            status = self._policy.classify(error, attempts=entry.attempts)

            if status is None:
                raise

            delay = (
                self._policy.delay(attempts=entry.attempts)
                if status is QuarantineStatus.WAITING
                else None
            )

            await self._retry.run(partial(self._fail, entry, delay))

            logger.warning(
                "Quarantined event rejected",
                extra={
                    "log_type": LogType.DEV,
                    "quarantine_id": entry.id,
                    "attempt": entry.attempts + 1,
                    "error_type": type(error).__name__,
                    "status": status.value,
                    "retry_after_seconds": delay.total_seconds() if delay else None,
                },
            )
            return status

        return QuarantineStatus.ADMITTED

    async def _admit(self, entry: QuarantineEntry, event: BaseIntegrationEvent) -> None:
        async with self._transactional_manager.transaction():
            try:
                async with self._transactional_manager.transaction(nested=True):
                    await self._inbox.add(event, subscription=InboxSubscription.COMMAND)

            except InboxMessageAlreadyExistException as error:
                if error.event_id != event.event_id:
                    raise

            await self._quarantine.admit(entry, event=event)

    async def _fail(self, entry: QuarantineEntry, delay: timedelta | None) -> None:
        async with self._transactional_manager.transaction():
            await self._quarantine.retry_failed(entry, retry_after=delay)
