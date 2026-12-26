from dataclasses import replace
from uuid import UUID, uuid4

from dishka import AsyncContainer
from sqlalchemy import select, update

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.observations import role_update
from tests.factories.quarantine_record import admit_observation, kafka_record


async def admit_role_snapshot(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> UUID:
    first = replace(role_observed, stream_position=1)
    snapshot = replace(
        role_update(first),
        source="reconciliation",
        action="snapshot",
        delivery="import",
        sync_id=uuid4(),
    )

    return await admit_snapshot(queue_request, first, snapshot)


async def admit_snapshot(
    queue_request: AsyncContainer,
    first: GuildRoleObservedIntegrationEvent | GuildMemberObservedIntegrationEvent,
    snapshot: GuildRoleObservedIntegrationEvent | GuildMemberObservedIntegrationEvent,
) -> UUID:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)

    for event in (first, snapshot):
        async with session.begin():
            await inbox.add(event, subscription=InboxSubscription.COMMAND)

        assert await processor.process_next() is MessageStatus.PROCESSED

        if isinstance(event, GuildMemberObservedIntegrationEvent):
            assert await evidence.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        receipt = DirectoryObservationModel
        await session.execute(
            update(receipt)
            .where(receipt.event_id == snapshot.event_id)
            .values(command_delivery_id=None)
        )
        entry = await admit_observation(quarantine, snapshot)
        barrier = InboxProcessingBarrierModel
        query = select(barrier.id).where(barrier.quarantine_id == entry.id)

        return (await session.scalars(query)).one()


async def admit_duplicate_checkpoint(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    *,
    offset: int = 0,
) -> UUID:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    duplicate = replace(coverage_changed, event_id=uuid4())
    pending = ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True)

    for event in (coverage_changed, duplicate):
        async with session.begin():
            await inbox.add(event, subscription=InboxSubscription.COMMAND)

        assert await processor.process_next() is MessageStatus.PROCESSED

    async with session.begin():
        entry = await quarantine.register(
            replace(kafka_record(), offset=offset),
            error_code="schema",
            barriers=(pending,),
        )
        await quarantine.admit(entry, event=duplicate)

        barrier = InboxProcessingBarrierModel
        query = select(barrier.id).where(barrier.quarantine_id == entry.id)

        return (await session.scalars(query)).one()
