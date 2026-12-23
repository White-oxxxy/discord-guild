import asyncio
from dataclasses import dataclass
from datetime import datetime
from time import monotonic
from typing import ClassVar, override
from uuid import UUID

from sqlalchemy import event, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.group_search import GroupSearch

type Position = tuple[str, datetime, UUID]

_SCAN = """
    SELECT queue_key, event_created_at, id
    FROM inbox_deliveries@ix_group_history
    WHERE subscription='command' AND source_context='Collector'
      AND aggregate_type='DiscordObservation'
"""


@dataclass(
    slots=True,
    kw_only=True,
)
class BatchGroupSearch(GroupSearch):
    scan: ClassVar[str] = _SCAN
    bound_end: bool = False
    size: int
    pause_between: bool
    rows: int = 0
    locked: int = 0
    turns: int = 0

    async def _end(self) -> Position | None:
        async with self.session.begin():
            if self.bound_end:
                await self.session.execute(
                    text("SET LOCAL statement_timeout = '500ms'")
                )

            result = await self.session.execute(
                text(
                    self.scan
                    + " ORDER BY queue_key DESC, event_created_at DESC, id DESC LIMIT 1"
                )
            )
            last = result.first()
            return (last.queue_key, last.event_created_at, last.id) if last else None

    async def _batch(
        self, after: Position | None, end: Position, skip: bool
    ) -> tuple[list[str], Position | None, bool]:
        query = (
            self.scan
            + " AND (queue_key, event_created_at, id) <= (:last, :until, :end_id)"
        )
        params: dict[str, object] = dict(
            last=end[0], until=end[1], end_id=end[2], size=self.size
        )
        if after is not None:
            query += " AND (queue_key, event_created_at, id) > (:key, :at, :identity)"
            params.update(key=after[0], at=after[1], identity=after[2])

        query += " ORDER BY queue_key, event_created_at, id LIMIT :size"
        self.pages += 1
        async with self.session.begin():
            await self.session.execute(text("SET LOCAL statement_timeout = '500ms'"))
            items = (await self.session.execute(text(query), params)).all()
            if not items:
                return [], None, False

            self.rows += len(items)
            row = InboxDeliveryModel
            due = or_(row.next_attempt_at.is_(None), row.next_attempt_at <= func.now())
            statement = (
                select(row.id, row.status, due.label("due"))
                .where(row.id.in_([item.id for item in items]))
                .with_for_update(skip_locked=True)
            )
            states = {item.id: item for item in await self.session.execute(statement)}
            await self.session.rollback()

        self.locked += len(items) - len(states)
        keys: list[str] = []
        previous = after[0] if after else None
        position = None
        for item in items:
            position = (item.queue_key, item.event_created_at, item.id)
            if previous != item.queue_key:
                previous = item.queue_key
                skip = False
            if skip:
                continue

            state = states.get(item.id)
            if state is not None and state.status in (
                MessageStatus.PROCESSED,
                MessageStatus.FAILED,
            ):
                continue

            skip = True
            if (
                state is not None
                and state.status == MessageStatus.PENDING
                and state.due
            ):
                keys.append(item.queue_key)
                if len(keys) == 16:
                    break

        return keys, position, skip

    @override
    async def search(self, engine: AsyncEngine, after: str = "") -> str:
        assert not after
        event.listen(engine.sync_engine, "before_cursor_execute", self.count)
        try:
            end = await self._end()
            position = None
            skip = False
            while end is not None:
                self.turns += 1
                for _ in range(8):
                    start = monotonic()
                    keys, position, skip = await self._batch(position, end, skip)
                    self.page_seconds += monotonic() - start
                    for key in keys:
                        if await self.process(key):
                            return "committed"
                    if position is None or position >= end:
                        return "exhausted"

                if self.pause_between:
                    self.pauses += 1
                await asyncio.sleep(0.5 if self.pause_between else 0)
            return "exhausted"
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", self.count)
