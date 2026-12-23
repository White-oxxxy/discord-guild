import asyncio
from dataclasses import replace
from time import monotonic

import pytest
from dishka import AsyncContainer
from sqlalchemy import event
from sqlalchemy.engine import ExceptionContext
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.candidate import (
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from tests.fixtures.member_candidates import (
    CandidateSearch,
    available_candidates,
    read_candidates,
)
from tests.fixtures.member_recovery import MemberRecoveryTrace


def count_queries(engine: AsyncEngine, trace: MemberRecoveryTrace) -> None:
    def query(
        _connection: object, _cursor: object, statement: str, *args: object
    ) -> None:
        if "released" not in trace.milestones:
            trace.samples["sql"] += 1
            if "inbox_deliveries" in statement:
                trace.samples["inbox_sql"] += 1

    def error(context: ExceptionContext) -> None:
        if (
            "released" not in trace.milestones
            and getattr(context.original_exception, "sqlstate", None) == "40001"
        ):
            trace.samples["conflicts"] += 1

    event.listen(engine.sync_engine, "before_cursor_execute", query)
    event.listen(engine.sync_engine, "handle_error", error)


async def install_refill(
    app: AsyncContainer,
    search: CandidateSearch,
    trace: MemberRecoveryTrace,
    patch: pytest.MonkeyPatch,
) -> None:
    selector = (await app.get(InboxSelectors)).command
    if search == "paged":
        selector.buffer.settings = replace(
            selector.buffer.settings, candidate_batch_size=1
        )

    blocked: InboxCandidatePage | None = None
    deadline = 0.0

    async def next_page() -> InboxCandidatePage:
        nonlocal blocked, deadline
        if blocked is not None:
            trace.samples["rechecks"] += 1
            unlocked = await available_candidates(app, blocked)
            if unlocked.heads or monotonic() >= deadline:
                blocked = None

        if blocked is not None:
            trace.samples["excluded"] += 1
            return await read_candidates(
                app, historical=False, blocked=blocked.heads[0][1]
            )

        page = await read_candidates(app, historical=True)
        if not page.heads:
            return page

        trace.samples["probes"] += 1
        available = await available_candidates(app, page)
        if page.heads[0] not in available.heads:
            blocked = replace(page, heads=page.heads[:1])
            deadline = monotonic() + 8
            trace.record("blocked")

        if not available.heads and blocked is not None:
            trace.samples["skips"] += 1
            return await read_candidates(
                app, historical=False, blocked=blocked.heads[0][1]
            )

        return available

    if search == "expired":
        selector.load(await next_page())
        assert selector.first() is not None
        await asyncio.sleep(selector.buffer.settings.candidate_ttl_ms / 1000 + 0.05)
        assert selector.first() is None
        trace.record("expired")

    original = InboxProcessor._search
    idle_since: float | None = None

    async def refill(
        processor: InboxProcessor,
    ) -> InboxCandidatePage | MessageStatus | None:
        nonlocal idle_since
        if processor.selector is not selector:
            return await original(processor)

        if idle_since is not None:
            interval = monotonic() - idle_since
            trace.samples["resumed"] += 1
            if interval < 0.49:
                trace.samples["early_poll"] += 1
            print(f"phase=refill_idle seconds={interval:.4f}", flush=True)
            idle_since = None

        trace.samples["pages"] += 1
        try:
            page = await next_page()
            if page.heads:
                trace.samples["loads"] += 1
                return page

            selector.reset()
            trace.samples["idle"] += 1
            idle_since = monotonic()
            return None
        except Exception:
            trace.samples["refill_errors"] += 1
            raise

    patch.setattr(InboxProcessor, "_search", refill)
