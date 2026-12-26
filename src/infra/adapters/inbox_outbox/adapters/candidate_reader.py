from collections.abc import Sequence
from dataclasses import dataclass
from typing import override

from sqlalchemy import ColumnElement, Subquery, func, select, tuple_, union_all
from sqlalchemy.dialects.postgresql import distinct_on
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from src.infra.adapters.inbox_outbox.adapters.barrier import InboxBarrierQuery
from src.infra.adapters.inbox_outbox.candidates.models import (
    InboxCandidate,
    InboxCandidateCursor,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import (
    CANDIDATE_BATCH_SIZE,
    InboxCandidateReader,
    InboxPageReader,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.session import ReadSession


def has_deferred_predecessor() -> ColumnElement[bool]:
    delivery = InboxDeliveryModel
    deferred = aliased(delivery)
    blocked = select(deferred.id).where(
        deferred.subscription == delivery.subscription,
        deferred.source_context == delivery.source_context,
        deferred.aggregate_type == delivery.aggregate_type,
        deferred.queue_key == delivery.queue_key,
        deferred.status == MessageStatus.PENDING,
        deferred.next_attempt_at > func.now(),
        tuple_(deferred.event_created_at, deferred.id)
        <= tuple_(delivery.event_created_at, delivery.id),
    )

    return blocked.exists()


def _heads(
    subscription: InboxSubscription,
    excluded: Sequence[InboxCandidate],
    *,
    filtered: bool = False,
) -> Subquery:
    row = InboxDeliveryModel
    key = (row.source_context, row.aggregate_type, row.queue_key)
    statement = (
        select(*key, row.event_created_at, row.id)
        .ext(distinct_on(*key))
        .where(
            row.subscription == subscription,
            ~has_deferred_predecessor(),
            row.status.in_((MessageStatus.PENDING, MessageStatus.PROCESSING)),
        )
        .order_by(*key, row.event_created_at, row.id)
    )

    skipped = [
        (item.source_context, item.aggregate_type, item.queue_key)
        for item in excluded
        if item.subscription == subscription
    ]
    if skipped:
        statement = statement.where(tuple_(*key).not_in(skipped))

    if not filtered:
        return statement.subquery()

    directory = InboxBarrierQuery.directory()
    allowed = InboxBarrierQuery.allowed(subscription).where(
        row.status.in_((MessageStatus.PENDING, MessageStatus.PROCESSING)),
    )

    if skipped:
        allowed = allowed.where(tuple_(*key).not_in(skipped))

    return union_all(
        statement.where(~directory),
        statement.where(directory, row.id.in_(allowed)),
    ).subquery()


@dataclass
class SQLAlchemyInboxCandidateReader(InboxCandidateReader):
    _session: AsyncSession

    @override
    async def find_batch(
        self,
        *,
        subscription: InboxSubscription,
        excluded: Sequence[InboxCandidate] = (),
    ) -> tuple[InboxCandidate, ...]:
        heads = _heads(
            subscription,
            excluded,
            filtered=await InboxBarrierQuery.active(self._session),
        )
        batch = (
            select(heads.c.source_context, heads.c.aggregate_type, heads.c.queue_key)
            .order_by(heads.c.event_created_at, heads.c.id)
            .limit(CANDIDATE_BATCH_SIZE)
        )
        results = await self._session.execute(batch)

        return tuple(
            InboxCandidate(
                subscription=subscription,
                source_context=result.source_context,
                aggregate_type=result.aggregate_type,
                queue_key=result.queue_key,
            )
            for result in results
        )

    @override
    async def read_page(
        self,
        *,
        subscription: InboxSubscription,
        blocked: InboxCandidate | None,
        cursor: InboxCandidateCursor | None,
        size: int,
    ) -> InboxCandidatePage:
        heads = _heads(
            subscription,
            (blocked,) if blocked else (),
            filtered=await InboxBarrierQuery.active(self._session),
        )
        time, identity = heads.c.event_created_at, heads.c.id
        position = tuple_(time, identity)
        page = select(heads).order_by(time, identity).limit(size)

        if cursor is None:
            newest = (time.desc(), identity.desc())
            page = page.add_columns(
                func.first_value(time).over(order_by=newest).label("last_time"),
                func.first_value(identity).over(order_by=newest).label("last_id"),
            )
        else:
            page = page.where(position <= tuple_(*cursor.through))

            if cursor.after is not None:
                page = page.where(position > tuple_(*cursor.after))

        rows = (await self._session.execute(page)).all()

        if not rows:
            return InboxCandidatePage(heads=(), through=None)

        through = cursor.through if cursor else (rows[0].last_time, rows[0].last_id)

        if len(rows) < size:
            through = (rows[-1].event_created_at, rows[-1].id)

        return InboxCandidatePage(
            through=through,
            heads=tuple(
                (
                    (item.event_created_at, item.id),
                    InboxCandidate(
                        subscription=subscription,
                        source_context=item.source_context,
                        aggregate_type=item.aggregate_type,
                        queue_key=item.queue_key,
                    ),
                )
                for item in rows
            ),
        )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SQLAlchemyInboxPageReader(InboxPageReader):
    _sessions: async_sessionmaker[ReadSession]

    @override
    async def read_page(
        self,
        *,
        subscription: InboxSubscription,
        blocked: InboxCandidate | None,
        cursor: InboxCandidateCursor | None,
        size: int,
    ) -> InboxCandidatePage:
        async with self._sessions.begin() as session:
            return await SQLAlchemyInboxCandidateReader(session).read_page(
                subscription=subscription,
                blocked=blocked,
                cursor=cursor,
                size=size,
            )
