from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, override
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.candidates.models import (
    InboxCandidate,
    InboxCandidateCursor,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.candidate_reader import (
    CANDIDATE_BATCH_SIZE,
    InboxCandidateReader,
)

type Variant = Literal["current", "heads", "active"]

KEY = "subscription, source_context, aggregate_type, queue_key"
ACTIVE = "status IN ('PENDING', 'PROCESSING')"
DUE = "coalesce(next_attempt_at, TIMESTAMPTZ '1970-01-01')"
GROUP = """
    subscription = 'command' AND source_context = 'Collector'
    AND aggregate_type = 'DiscordObservation' AND queue_key = :guild
"""


@dataclass
class PartitionPrototype(InboxCandidateReader):
    session: AsyncSession
    variant: Variant

    @property
    def table(self) -> str:
        return f"bench_{self.variant}"

    @property
    def position(self) -> str:
        return ", event_created_at, id" if self.variant == "heads" else ""

    async def create(self) -> None:
        if self.variant == "current":
            return

        extra = (
            ", head_created_at TIMESTAMPTZ NOT NULL, head_id UUID NOT NULL"
            if self.variant == "heads"
            else ""
        )
        order = ", head_created_at, head_id" if self.variant == "heads" else ""

        await self.session.execute(
            text(f"""
            CREATE TABLE {self.table} (
                subscription STRING NOT NULL, source_context STRING NOT NULL,
                aggregate_type STRING NOT NULL, queue_key STRING NOT NULL,
                available_at TIMESTAMPTZ NOT NULL {extra},
                PRIMARY KEY ({KEY}),
                INDEX ready (subscription, available_at {order})
            )
        """)
        )

    async def restore(self) -> None:
        await self.session.execute(
            text(f"""
            INSERT INTO {self.table}
            SELECT DISTINCT ON ({KEY}) {KEY}, {DUE} {self.position}
            FROM inbox_deliveries WHERE {ACTIVE}
            ORDER BY {KEY}, event_created_at, id
        """)
        )

    async def size(self) -> int:
        ranges = await self.session.execute(
            text(f"SHOW RANGES FROM TABLE {self.table} WITH DETAILS")
        )
        return sum(row.span_stats["live_bytes"] for row in ranges)

    async def append(self, guild: str, identity: UUID) -> None:
        if self.variant == "current":
            return

        if self.variant == "active":
            await self.refresh(guild, appending=True)
            return

        await self.session.execute(
            text(f"""
            INSERT INTO bench_heads AS h
            SELECT {KEY}, {DUE}, event_created_at, id
            FROM inbox_deliveries
            WHERE subscription = 'command' AND event_id = :identity
            ON CONFLICT ({KEY}) DO UPDATE SET
                available_at = excluded.available_at,
                head_created_at = excluded.head_created_at,
                head_id = excluded.head_id
            WHERE (excluded.head_created_at, excluded.head_id)
                < (h.head_created_at, h.head_id)
        """),
            dict(identity=identity),
        )

    async def refresh(self, guild: str, *, appending: bool = False) -> None:
        if self.variant == "current":
            return

        params = dict(guild=guild)
        extra = (
            ", head_created_at = excluded.head_created_at, head_id = excluded.head_id"
            if self.variant == "heads"
            else ""
        )
        condition = "WHERE p.available_at != excluded.available_at" if appending else ""
        result = await self.session.scalar(
            text(f"""
            INSERT INTO {self.table} AS p
            SELECT {KEY}, {DUE} {self.position}
            FROM inbox_deliveries WHERE {GROUP} AND {ACTIVE}
            ORDER BY event_created_at, id LIMIT 1
            ON CONFLICT ({KEY}) DO UPDATE SET available_at = excluded.available_at {extra} {condition}
            RETURNING queue_key
        """),
            params,
        )

        if result is None and not appending:
            await self.session.execute(
                text(f"DELETE FROM {self.table} WHERE {GROUP}"), params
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
        raise AssertionError("Partition comparison uses the baseline batch reader")

    @override
    async def find_batch(
        self,
        *,
        subscription: InboxSubscription,
        excluded: Sequence[InboxCandidate] = (),
    ) -> tuple[InboxCandidate, ...]:
        assert self.variant != "current"
        params: dict[str, object] = dict(subscription=subscription.value)
        skip = ""

        for i, item in enumerate(excluded):
            if item.subscription == subscription:
                skip += f" AND (source_context, aggregate_type, queue_key) != (:s{i}, :a{i}, :q{i})"
                params[f"s{i}"] = item.source_context
                params[f"a{i}"] = item.aggregate_type
                params[f"q{i}"] = item.queue_key

        order = (
            "head_created_at, head_id"
            if self.variant == "heads"
            else "source_context, aggregate_type, queue_key"
        )
        rows = await self.session.execute(
            text(f"""
            SELECT {KEY} FROM {self.table}
            WHERE subscription = :subscription AND available_at <= now() {skip}
            ORDER BY available_at, {order}
            LIMIT {CANDIDATE_BATCH_SIZE}
        """),
            params,
        )

        return tuple(
            InboxCandidate(
                subscription=subscription,
                source_context=row.source_context,
                aggregate_type=row.aggregate_type,
                queue_key=row.queue_key,
            )
            for row in rows
        )
