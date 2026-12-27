from dataclasses import replace
from datetime import timedelta
from uuid import UUID, uuid4

from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.revise_member_history.command import (
    ReviseMemberHistoryCommand,
)
from src.application.command.member.revise_member_history.handler import (
    ReviseMemberHistoryCommandHandler,
)
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildHistoryIntegrationEvent,
)
from src.infra.db.convertors.outbox import OutboxMessageModelConvertor
from src.infra.db.models.outbox import OutboxMessageModel

type Publications = dict[UUID, BaseIntegrationEvent]


async def pending(request: AsyncContainer) -> Publications:
    session = await request.get(AsyncSession)
    mapper = await request.get(OutboxEventMapper)
    statement = select(OutboxMessageModel).where(
        OutboxMessageModel.status == MessageStatus.PENDING
    )

    async with session.begin():
        rows = await session.scalars(statement)
        return {
            row.event_id: mapper.to_event(OutboxMessageModelConvertor.from_orm(row))
            for row in rows
        }


async def verify_history(request: AsyncContainer, publications: Publications) -> None:
    session = await request.get(AsyncSession)
    reader = await request.get(MemberHistoryReader)
    convertor = await request.get(DirectoryEventConvertor)

    async with session.begin():
        end = await reader.latest_position("11")
        rows = await reader.read_page("11", after=0, through=end, limit=100)

    assert [row.stream_position for row in rows] == list(range(1, end + 1))
    assert {row.event_id: convertor.to_outbox_event(row) for row in rows} == {
        key: event
        for key, event in publications.items()
        if isinstance(event, GuildHistoryIntegrationEvent)
    }


async def revise(
    request: AsyncContainer, observation: GuildMemberObservedIntegrationEvent
) -> None:
    session = await request.get(AsyncSession)
    store = await request.get(EventStore)
    handler = await request.get(ReviseMemberHistoryCommandHandler)
    key = StreamKey(
        aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
    )

    async with session.begin():
        stream = await store.find_stream(key)
        assert stream is not None
        events = await store.load(stream)
        correction = ReviseMemberHistoryCommand(
            guild_id="11",
            user_id="22",
            observation_id=uuid4(),
            source="reconciliation",
            source_key="review:1",
            delivery="import",
            stream_position=observation.stream_position + 1,
            observed_at=observation.observed_at + timedelta(seconds=1),
            fact_id=events[0].id,
            expected_version=len(events),
            action="correct",
            occurred_at=observation.observed_at - timedelta(days=2),
        )
        await handler.handle(correction)

    async with session.begin():
        history = await store.load(stream)
        await handler.handle(
            replace(
                correction,
                action="retract",
                occurred_at=None,
                observation_id=uuid4(),
                source_key="review:2",
                stream_position=correction.stream_position + 1,
                expected_version=len(history),
            )
        )
