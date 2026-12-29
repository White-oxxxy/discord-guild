from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal
from typing import override

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberFactDomainEvent,
    MemberFactRevisionDomainEvent,
)
from src.domain.event_store.base import MEMBER_HISTORY, SequenceEntry
from src.domain.uuid7 import uuid7_native
from src.infra.adapters.event_store.exception import InvalidSequenceCountException
from src.infra.adapters.event_store.observer import SequenceAppendObserver
from src.infra.db.models.event_store import (
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)


@dataclass(
    slots=True,
    kw_only=True,
)
class EventSequences:
    _session: AsyncSession

    async def allocate(self, name: str, key: str, count: int) -> range:
        if type(count) is not int or count < 1:
            raise InvalidSequenceCountException()

        statement = insert(EventSequenceModel).values(
            sequence_name=name,
            sequence_key=key,
            last_position=Decimal(count),
        )
        statement = statement.on_conflict_do_update(
            index_elements=[
                EventSequenceModel.sequence_name,
                EventSequenceModel.sequence_key,
            ],
            set_={
                "last_position": EventSequenceModel.last_position
                + statement.excluded.last_position
            },
        )
        result = await self._session.execute(
            statement.returning(EventSequenceModel.last_position)
        )
        last = int(result.scalar_one())

        return range(last - count + 1, last + 1)

    async def append(
        self,
        saved: list[tuple[DomainEvent, DomainEventModel]],
    ) -> list[SequenceEntry]:
        groups: dict[tuple[str, str], list[tuple[DomainEvent, DomainEventModel]]] = (
            defaultdict(list)
        )

        for event, model in saved:
            if isinstance(
                event, (GuildMemberFactDomainEvent, MemberFactRevisionDomainEvent)
            ):
                guild_id = event.observation.key.guild_id.value
                groups[MEMBER_HISTORY, guild_id].append((event, model))

        entries: list[SequenceEntry] = []

        for name, key in sorted(groups):
            group = groups[name, key]
            positions = await self.allocate(name, key, len(group))

            for position, (event, model) in zip(positions, group, strict=True):
                entry = SequenceEntry(
                    id=uuid7_native(),
                    sequence_name=name,
                    sequence_key=key,
                    position=position,
                    recorded_at=model.recorded_at,
                    event=event,
                )
                entries.append(entry)
                self._session.add(
                    EventSequenceEntryModel(
                        id=entry.id,
                        domain_event_id=event.id,
                        sequence_name=name,
                        sequence_key=key,
                        position=Decimal(position),
                        recorded_at=entry.recorded_at,
                    )
                )

        if entries:
            await self._session.flush()

        return entries


@dataclass(
    slots=True,
    kw_only=True,
)
class ObservedEventSequences(EventSequences):
    _observer: SequenceAppendObserver

    @override
    async def append(
        self,
        saved: list[tuple[DomainEvent, DomainEventModel]],
    ) -> list[SequenceEntry]:
        entries = await super().append(saved)

        if entries:
            await self._observer.appended(entries)

        return entries
