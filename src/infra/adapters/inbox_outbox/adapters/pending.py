from sqlalchemy import ColumnElement, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel


async def next_pending[T: (InboxDeliveryModel, OutboxMessageModel)](
    session: AsyncSession,
    model: type[T],
    *filters: ColumnElement[bool],
) -> T | None:
    key = (
        InboxDeliveryModel.queue_key
        if model is InboxDeliveryModel
        else OutboxMessageModel.aggregate_id
    )

    aggregate = (model.source_context, model.aggregate_type, key)
    candidates = (
        select(
            model.id,
            model.source_context,
            model.aggregate_type,
            key.label("partition_key"),
        )
        .where(
            *filters,
            model.status.in_((MessageStatus.PENDING, MessageStatus.PROCESSING)),
        )
        .order_by(model.event_created_at, model.id)
        .limit(1)
    )

    while (candidate := (await session.execute(candidates)).first()) is not None:
        statement = (
            select(model)
            .where(
                *filters,
                model.id == candidate.id,
                model.status == MessageStatus.PENDING,
            )
            .with_for_update(skip_locked=True)
        )
        message = await session.scalar(statement)

        if message is not None:
            return message

        candidates = candidates.where(
            tuple_(*aggregate)
            != tuple_(
                candidate.source_context,
                candidate.aggregate_type,
                candidate.partition_key,
            )
        )

    return None
