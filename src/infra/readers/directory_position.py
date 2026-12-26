from dataclasses import dataclass
from decimal import Decimal
from typing import override
from uuid import UUID

from sqlalchemy import Select, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.domain.values.entity import EntityIdValue
from src.infra.adapters.inbox_outbox.adapters.barrier import InboxBarrierQuery
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_audit import MemberAuditEvidenceModel


@dataclass(
    slots=True,
    kw_only=True,
)
class SQLAlchemyDirectoryPositionReader(DirectoryPositionReader):
    _session: AsyncSession

    @staticmethod
    def _position(guild_id: str) -> Select[Decimal]:
        return select(DirectoryProgressModel.applied_position).where(
            DirectoryProgressModel.guild_id == guild_id
        )

    @override
    async def applied_position(self, guild_id: str) -> int:
        position = await self._session.scalar(self._position(guild_id))

        return int(position) if position is not None else 0

    @override
    async def confirmed_position(self, guild_id: str) -> int | None:
        applied = self._position(guild_id).scalar_subquery()
        statement = select(func.coalesce(applied, Decimal(0))).where(
            ~InboxBarrierQuery.restriction(guild_id)
        )
        position = await self._session.scalar(statement)

        return int(position) if position is not None else None

    @override
    async def latest_member_position(self, guild_id: str, user_id: str) -> int:
        return await self._latest(guild_id, "guild.member.observed", user_id)

    @override
    async def clear_member_interval(
        self,
        guild_id: str,
        user_id: str,
        *,
        after: int,
        before: int,
        evidence_id: UUID | None = None,
    ) -> bool:
        if before <= after:
            return False

        if before == after + 1:
            return evidence_id is None

        receipt = DirectoryObservationModel
        allowed = receipt.event_type.in_(
            ("guild.role.observed", "guild.directory_sync.observed")
        ) | (
            (receipt.event_type == "guild.member.observed")
            & (receipt.entity_id != user_id)
        )

        if evidence_id is not None:
            allowed |= (receipt.event_type == "guild.member_audit.observed") & (
                receipt.observation_id == evidence_id
            )

        statement = (
            select(func.count())
            .select_from(receipt)
            .where(
                receipt.command_applied,
                receipt.guild_id == guild_id,
                receipt.stream_position > Decimal(after),
                receipt.stream_position < Decimal(before),
                allowed,
            )
        )

        return await self._session.scalar(statement) == before - after - 1

    @override
    async def single_member_audit(
        self,
        guild_id: str,
        user_id: str,
        *,
        after: int,
        before: int,
    ) -> EntityIdValue | None:
        receipt = DirectoryObservationModel
        audit = MemberAuditEvidenceModel
        event = DomainEventModel
        statement = (
            select(audit.aggregate_id)
            .join(event, event.aggregate_id == audit.aggregate_id)
            .join(receipt, receipt.observation_id == event.observation_id)
            .where(
                audit.guild_id == guild_id,
                audit.user_id == user_id,
                receipt.command_applied,
                receipt.guild_id == guild_id,
                receipt.event_type == "guild.member_audit.observed",
                receipt.stream_position > Decimal(after),
                receipt.stream_position < Decimal(before),
            )
            .limit(2)
        )
        candidates = (await self._session.scalars(statement)).all()

        return EntityIdValue(candidates[0]) if len(candidates) == 1 else None

    @override
    async def latest_role_position(self, guild_id: str, role_id: str) -> int:
        return await self._latest(guild_id, "guild.role.observed", role_id)

    async def _latest(self, guild_id: str, event_type: str, entity_id: str) -> int:
        receipt = DirectoryObservationModel
        statement = (
            select(receipt.stream_position)
            .where(
                receipt.command_applied,
                receipt.guild_id == guild_id,
                receipt.event_type == event_type,
                receipt.entity_id == entity_id,
            )
            .order_by(receipt.stream_position.desc())
            .limit(1)
        )
        position = await self._session.scalar(statement)

        return int(position) if position is not None else 0
