from collections.abc import Awaitable, Callable
from dataclasses import replace
from time import perf_counter

from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import Guard, acquire, finish
from tests.factories.guild_barrier import GuildBarrierProbe
from tests.factories.quarantine_record import kafka_record


class DeliveryBlockedError(Exception):
    pass


async def register_barrier(scope: AsyncContainer, offset: int = 1) -> None:
    session = await scope.get(AsyncSession)
    quarantine = await scope.get(Quarantine)

    async with session.begin():
        revisions = await acquire(session, Guard.LOCK, "11")
        await quarantine.register(
            replace(kafka_record(), offset=offset),
            error_code="inbox_message_conflict",
            barriers=(
                ProcessingBarrier(
                    scope=BarrierScope.GUILD,
                    guild_id="11",
                    first_blocked_position=1,
                ),
            ),
        )
        await finish(session, Guard.LOCK, revisions, advance=False)


async def guarded_delivery(
    scope: AsyncContainer,
    processor: InboxProcessor,
    *,
    after_write: Callable[[], Awaitable[None]] | None = None,
    acquired: list[float] | None = None,
) -> MessageStatus | None:
    session = await scope.get(AsyncSession)
    probe = GuildBarrierProbe(session=session)

    async def handle(event: BaseIntegrationEvent) -> None:
        assert isinstance(event, GuildMemberObservedIntegrationEvent)
        revisions = await acquire(session, Guard.LOCK, event.guild_id)

        if acquired is not None:
            acquired.append(perf_counter())

        row = InboxDeliveryModel
        selected = select(row.id).where(
            row.event_id == event.event_id, row.subscription == processor.subscription
        )
        if await session.scalar(probe.eligible(selected)) is None:
            raise DeliveryBlockedError

        await processor._handle(event)
        await finish(session, Guard.LOCK, revisions, advance=False)

        if after_write is not None:
            await after_write()

    return await replace(processor, _handle=handle).process_next()
