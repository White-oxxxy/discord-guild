from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberLeftDomainEvent,
    GuildMemberOpeningDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.policies.member_audit import MemberAuditPolicy
from src.domain.values.member.base import MemberKey
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_audit import MemberAuditEvidenceModel


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberAuditProjection:
    _session: AsyncSession
    _events: DomainEventModelMapper

    async def apply(self, events: list[DomainEvent], store: EventStore) -> None:
        for event in events:
            if isinstance(
                event,
                (
                    GuildMemberAuditObservedDomainEvent,
                    GuildMemberOpeningDomainEvent,
                    GuildMemberLeftDomainEvent,
                    MemberRoleAssignedDomainEvent,
                    MemberRoleRemovedDomainEvent,
                    MemberFactTimeConfirmedDomainEvent,
                ),
            ):
                break
        else:
            return

        key = event.observation.key
        guild_id = key.guild_id.value
        user_id = key.user_id.value

        if isinstance(event, GuildMemberAuditObservedDomainEvent):
            self._session.add(
                MemberAuditEvidenceModel(
                    aggregate_id=event.aggregate_id.value,
                    guild_id=guild_id,
                    user_id=user_id,
                    fact_ids=[],
                )
            )
            await self._session.flush()

        await self.rebuild(key, store)

    async def rebuild(self, key: MemberKey, store: EventStore) -> None:
        statement = (
            select(MemberAuditEvidenceModel, DomainEventModel)
            .join(
                DomainEventModel,
                DomainEventModel.aggregate_id == MemberAuditEvidenceModel.aggregate_id,
            )
            .where(
                MemberAuditEvidenceModel.guild_id == key.guild_id.value,
                MemberAuditEvidenceModel.user_id == key.user_id.value,
            )
        )
        rows = (await self._session.execute(statement)).all()

        if not rows:
            return

        audits: list[GuildMemberAuditObservedDomainEvent] = []

        for _, row in rows:
            audit = self._events.from_orm(row)

            if (
                not isinstance(audit, GuildMemberAuditObservedDomainEvent)
                or audit.observation.key != key
            ):
                raise CorruptedStreamException()

            audits.append(audit)

        member_id = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER,
                guild_id=key.guild_id.value,
                entity_id=key.user_id.value,
            )
        )
        history = await store.load(member_id) if member_id is not None else []
        matches = MemberAuditPolicy(key, history).match(audits)

        for evidence, row in rows:
            facts = matches.get(row.event_id, ())
            evidence.membership_id = facts[0].membership_id if facts else None
            evidence.fact_ids = [str(fact.id) for fact in facts]

        await self._session.flush()
