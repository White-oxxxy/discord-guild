from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal
from itertools import batched
from typing import override
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.dto.history import MemberHistoryRevision
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.domain.event.base import DomainEvent
from src.domain.event.member import MemberFactTimeConfirmedDomainEvent
from src.domain.event_store.base import MEMBER_HISTORY, SequenceEntry
from src.infra.adapters.event_store.exception import InvalidSequencePageLimitException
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
        rows = await self._session.execute(statement)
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
        histories = await self._confirmation_histories(entries)

        return [
            MemberHistoryFactoryV1.from_entry(
                entry, histories.get(entry.event.aggregate_id.value, ())
            )
            for entry in entries
        ]

    async def _confirmation_histories(
        self, entries: list[SequenceEntry]
    ) -> dict[UUID, list[DomainEvent]]:
        targets = {
            entry.event.aggregate_id.value
            for entry in entries
            if isinstance(entry.event, MemberFactTimeConfirmedDomainEvent)
        }
        histories: dict[UUID, list[DomainEvent]] = defaultdict(list)

        for batch in batched(targets, 500):
            statement = (
                select(DomainEventModel)
                .where(DomainEventModel.aggregate_id.in_(batch))
                .order_by(
                    DomainEventModel.aggregate_id, DomainEventModel.aggregate_version
                )
            )

            for model in await self._session.scalars(statement):
                histories[model.aggregate_id].append(self._events.from_orm(model))

        return histories
