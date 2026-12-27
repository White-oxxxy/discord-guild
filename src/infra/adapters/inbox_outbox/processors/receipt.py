from dataclasses import dataclass
from functools import partial

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    StaleKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantinePendingException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord, QuarantineStatus
from src.infra.adapters.inbox_outbox.validators.checkpoint import (
    KafkaCheckpointValidator,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaInboxWriter:
    _inbox: Inbox
    _quarantine: Quarantine
    _checkpoints: KafkaCheckpointStore
    _manager: TransactionalManager
    _retry: TransactionRetry

    async def write(
        self,
        record: KafkaRecord,
        event: BaseIntegrationEvent,
        *,
        expected: KafkaCheckpoint,
    ) -> KafkaCheckpoint:
        KafkaCheckpointValidator.receipt(expected, record)

        return await self._retry.run(partial(self._write, record, event, expected))

    async def _write(
        self,
        record: KafkaRecord,
        event: BaseIntegrationEvent,
        expected: KafkaCheckpoint,
    ) -> KafkaCheckpoint:
        async with self._manager.transaction():
            entry = await self._quarantine.find(record)

            if entry is not None and entry.status is not QuarantineStatus.ADMITTED:
                raise QuarantinePendingException()

            replay = record.offset < expected.next_offset
            inserted = False

            if entry is None and not replay:
                inserted = await self._inbox.add_if_new(
                    event, subscription=InboxSubscription.COMMAND
                )

            if not inserted:
                await self._quarantine.confirm_admission(
                    record, expected=entry, event=event
                )

            if replay:
                if await self._checkpoints.read(expected.source) != expected:
                    raise StaleKafkaCheckpointException()

                return expected

            return await self._checkpoints.advance(expected, offset=record.offset)
