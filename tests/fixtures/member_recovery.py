import asyncio
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from time import monotonic
from uuid import UUID

import pytest
from sqlalchemy import event, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberRecoveryTrace:
    origin: float | None = None
    target: UUID | None = None
    transaction: str | None = None
    samples: Counter[str] = field(default_factory=Counter)
    longest: dict[str, float] = field(default_factory=dict)
    milestones: dict[str, float] = field(default_factory=dict)

    def record(self, name: str) -> None:
        if self.origin is not None:
            self.milestones.setdefault(name, round(monotonic() - self.origin, 4))

    def measure(self, name: str, start: float) -> None:
        if self.origin is not None and start >= self.origin:
            self.samples[name] += 1
            self.longest[name] = max(
                self.longest.get(name, 0), round(monotonic() - start, 4)
            )

    def _timed[**P, T](self, name: str, operation: Callable[P, T]) -> Callable[P, T]:
        def timed(*args: P.args, **kwargs: P.kwargs) -> T:
            start = monotonic()
            try:
                return operation(*args, **kwargs)
            finally:
                self.measure(name, start)

        return timed

    def track_pool(self, engine: AsyncEngine, patch: pytest.MonkeyPatch) -> None:
        sync = engine.sync_engine
        patch.setattr(
            sync, "raw_connection", self._timed("checkout", sync.raw_connection)
        )
        patch.setattr(
            sync.dialect, "connect", self._timed("connect", sync.dialect.connect)
        )

        started: dict[int, float] = {}

        def before(
            _conn: object, cursor: object, statement: str, *args: object
        ) -> None:
            if "inbox_deliveries" in statement:
                started[id(cursor)] = monotonic()

        def after(_conn: object, cursor: object, statement: str, *args: object) -> None:
            start = started.pop(id(cursor), None)
            if start is None or self.origin is None:
                return

            duration = monotonic() - start
            if duration > 0.25:
                print(
                    f"phase=recovery_sql start={start - self.origin:.3f} seconds={duration:.3f} "
                    f"skip={'SKIP LOCKED' in statement} sql={' '.join(statement.split())[:130]}",
                    flush=True,
                )

        event.listen(sync, "before_cursor_execute", before)
        event.listen(sync, "after_cursor_execute", after)

    async def track_claims(
        self, session: AsyncSession, target: UUID, patch: pytest.MonkeyPatch
    ) -> None:
        async with session.begin():
            self.target = await session.scalar(
                select(InboxDeliveryModel.id).where(
                    InboxDeliveryModel.event_id == target
                )
            )
        assert self.target is not None
        original = SQLAlchemyInboxAdapter._claim_by_id

        async def claim(
            adapter: SQLAlchemyInboxAdapter,
            identity: UUID,
            subscription: InboxSubscription,
        ) -> BaseIntegrationEvent | None:
            start = monotonic()
            if identity == self.target:
                self.record("claim_start")
            result = await original(adapter, identity, subscription)
            if identity == self.target and self.origin is not None:
                name = "retry" if result is not None else "miss"
                self.record(name)
                self.measure(name, start)
            return result

        patch.setattr(SQLAlchemyInboxAdapter, "_claim_by_id", claim)

    async def label(self, session: AsyncSession, *, limited: bool) -> None:
        if limited:
            await session.execute(
                text("SET LOCAL idle_in_transaction_session_timeout = '5s'")
            )
        idle = await session.scalar(text("SHOW idle_in_transaction_session_timeout"))
        print(f"phase=recovery_limit idle={idle}", flush=True)
        await session.execute(text("SET application_name = 'guild_member_recovery'"))
        self.transaction = await session.scalar(
            text(
                "SELECT txn_id::STRING FROM [SHOW CLUSTER TRANSACTIONS] WHERE application_name = 'guild_member_recovery'"
            )
        )
        assert self.transaction

    async def watch(self, engine: AsyncEngine, stop: asyncio.Event) -> None:
        async with engine.connect() as observer:
            while not stop.is_set():
                async with observer.begin():
                    active = await observer.scalar(
                        text(
                            "SELECT count(*) FROM [SHOW CLUSTER TRANSACTIONS] WHERE txn_id::STRING = :txn"
                        ),
                        {"txn": self.transaction},
                    )
                    waits = await observer.scalar(
                        text(
                            "SELECT count(*) FROM crdb_internal.cluster_locks "
                            "WHERE database_name = current_database() AND table_name = 'inbox_deliveries' AND NOT granted"
                        )
                    )
                if active:
                    self.samples["active"] += 1
                    self.record("active")
                else:
                    self.record("gone")
                if waits:
                    self.samples["waiting"] += 1
                    self.record("waiting")
                await asyncio.sleep(0.1)

    async def check_lock(self, engine: AsyncEngine) -> None:
        async with engine.connect() as probe:
            self.record("probe_start")
            await probe.scalar(
                select(InboxDeliveryModel.id)
                .where(InboxDeliveryModel.id == self.target)
                .with_for_update()
            )
            self.record("probe_lock")
            await probe.rollback()

    def report(self) -> None:
        self.record("stopped")
        print(f"phase=recovery_times {self.milestones}", flush=True)
        print(
            f"phase=recovery_counts {dict(self.samples)} max_seconds={self.longest}",
            flush=True,
        )
