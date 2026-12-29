from dataclasses import dataclass
from decimal import Decimal
from itertools import chain
from typing import override

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.dto.history import MemberHistoryRevision
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.domain.event.member import MemberFactRevisionDomainEvent
from src.domain.event_store.base import MEMBER_HISTORY, EventStore, SequenceEntry
from src.infra.adapters.event_store.exception import (
    InvalidSequencePageLimitException,
    SequenceGapException,
)
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.db.models.event_store import (
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)


@dataclass(
    slots=True,
    kw_only=True,
)
class SQLAlchemyMemberHistoryReader(MemberHistoryReader):
    _session: AsyncSession
    _events: DomainEventModelMapper
    _store: EventStore

    @override
    async def latest_position(self, guild_id: str) -> int:
        statement = select(EventSequenceModel.last_position).where(
            EventSequenceModel.sequence_name == MEMBER_HISTORY,
            EventSequenceModel.sequence_key == guild_id,
        )
        position = await self._session.scalar(statement)

        return int(position) if position is not None else 0

    @override
    async def read_page(
        self,
        guild_id: str,
        *,
        after: int,
        through: int,
        limit: int,
    ) -> list[MemberHistoryRevision]:
        if type(limit) is not int or limit < 1:
            raise InvalidSequencePageLimitException()

        statement = (
            select(EventSequenceEntryModel, DomainEventModel)
            .join(DomainEventModel)
            .where(
                EventSequenceEntryModel.sequence_name == MEMBER_HISTORY,
                EventSequenceEntryModel.sequence_key == guild_id,
                EventSequenceEntryModel.position > Decimal(after),
                EventSequenceEntryModel.position <= Decimal(through),
            )
            .order_by(EventSequenceEntryModel.position)
            .limit(limit)
        )
        rows = (await self._session.execute(statement)).all()
        expected = after + 1

        for entry, _ in rows:
            if entry.position != expected:
                raise SequenceGapException(MEMBER_HISTORY, guild_id, expected)

            expected += 1

        if (
            len(rows) < limit
            and expected <= through
            and expected <= await self.latest_position(guild_id)
        ):
            raise SequenceGapException(MEMBER_HISTORY, guild_id, expected)

        entries = [
            SequenceEntry(
                id=entry.id,
                sequence_name=entry.sequence_name,
                sequence_key=entry.sequence_key,
                position=int(entry.position),
                recorded_at=entry.recorded_at,
                event=self._events.from_orm(model),
            )
            for entry, model in rows
        ]
        targets = {
            entry.event.aggregate_id
            for entry in entries
            if isinstance(entry.event, MemberFactRevisionDomainEvent)
        }

        if not targets:
            return [MemberHistoryFactoryV1.from_entry(entry) for entry in entries]

        histories = await self._store.load_many(list(targets))
        history = chain.from_iterable(histories.values())

        return list(MemberHistoryFactoryV1.from_entries(entries, history))
