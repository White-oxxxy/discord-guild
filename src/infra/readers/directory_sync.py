from dataclasses import dataclass
from decimal import Decimal
from typing import override

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.readers.directory_sync.reader import (
    DirectorySyncItems,
    DirectorySyncReader,
)
from src.domain.values.directory_sync.base import DirectorySyncObservation
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel

_APPLIED_STATUSES = (MessageStatus.PROCESSING, MessageStatus.PROCESSED)


@dataclass(
    slots=True,
    kw_only=True,
)
class SQLAlchemyDirectorySyncReader(DirectorySyncReader):
    _session: AsyncSession

    @override
    async def completed(self, guild_id: str, first: int, through: int) -> list[str]:
        receipt = DirectoryObservationModel
        inbox = InboxMessageModel
        statement = (
            select(inbox.payload["sync_id"].as_string())
            .select_from(receipt)
            .join(InboxDeliveryModel, InboxDeliveryModel.event_id == receipt.event_id)
            .join(inbox, inbox.event_id == InboxDeliveryModel.event_id)
            .where(
                receipt.command_applied,
                receipt.guild_id == guild_id,
                receipt.stream_position.between(Decimal(first), Decimal(through)),
                receipt.event_type == "guild.directory_sync.observed",
                InboxDeliveryModel.subscription == InboxSubscription.COMMAND,
                InboxDeliveryModel.status.in_(_APPLIED_STATUSES),
                inbox.payload["status"].as_string() == "completed",
            )
            .order_by(receipt.stream_position)
        )

        return list(await self._session.scalars(statement))

    @override
    async def items(
        self,
        start: DirectorySyncObservation,
        finish: DirectorySyncObservation,
    ) -> DirectorySyncItems:
        receipt = DirectoryObservationModel
        inbox = InboxMessageModel
        members = start.scope == "members"
        event_type = "guild.member.observed" if members else "guild.role.observed"

        valid = (
            (receipt.event_type == event_type)
            & (receipt.stream_position > Decimal(start.stream_position))
            & (receipt.stream_position < Decimal(finish.stream_position))
        )
        statement = (
            select(
                func.count(receipt.entity_id.distinct()).filter(valid),
                func.count().filter(~valid),
            )
            .select_from(receipt)
            .join(InboxDeliveryModel, InboxDeliveryModel.event_id == receipt.event_id)
            .join(inbox, inbox.event_id == InboxDeliveryModel.event_id)
            .where(
                receipt.command_applied,
                receipt.guild_id == start.guild_id.value,
                InboxDeliveryModel.subscription == InboxSubscription.COMMAND,
                InboxDeliveryModel.status.in_(_APPLIED_STATUSES),
                inbox.payload["action"].as_string() == "snapshot",
                inbox.payload["sync_id"].as_string() == str(start.sync_id),
            )
        )
        count, invalid = (await self._session.execute(statement)).one()

        return DirectorySyncItems(processed_count=count, conflict=bool(invalid))

    @override
    async def member_count(
        self,
        start: DirectorySyncObservation,
        finish: DirectorySyncObservation,
    ) -> int | None:
        receipt = DirectoryObservationModel
        inbox = InboxMessageModel
        action = inbox.payload["action"].as_string()
        position = receipt.stream_position
        snapshot = (action == "snapshot") & (
            inbox.payload["sync_id"].as_string() == str(start.sync_id)
        )
        present = snapshot | action.in_(("add", "update"))

        members = (
            select(
                func.max(position).filter(present).label("present"),
                func.max(position).filter(action == "remove").label("removed"),
                func.count().filter(inbox.event_id.is_(None)).label("missing"),
            )
            .select_from(receipt)
            .outerjoin(
                InboxDeliveryModel,
                (InboxDeliveryModel.event_id == receipt.event_id)
                & (InboxDeliveryModel.subscription == InboxSubscription.COMMAND)
                & InboxDeliveryModel.status.in_(_APPLIED_STATUSES),
            )
            .outerjoin(inbox, inbox.event_id == InboxDeliveryModel.event_id)
            .where(
                receipt.command_applied,
                receipt.guild_id == start.guild_id.value,
                receipt.event_type == "guild.member.observed",
                position > Decimal(start.stream_position),
                position < Decimal(finish.stream_position),
            )
            .group_by(receipt.entity_id)
            .subquery()
        )

        rows = members.c
        active = rows.present.is_not(None) & (
            rows.removed.is_(None) | (rows.present > rows.removed)
        )
        statement = select(
            func.count().filter(active),
            func.count().filter(rows.missing > 0),
        )
        count, missing = (await self._session.execute(statement)).one()

        return None if missing else count
