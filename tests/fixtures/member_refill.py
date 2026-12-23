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
    InboxCandidateCursor,
    InboxCandidatePage,
)
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from tests.fixtures.member_candidates import (
    CandidateSearch,
    available_candidates,
    prepare_candidates,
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

    if search == "expired":
        await prepare_candidates(app, "snapshot", trace, None)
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
            page = await read_candidates(app, historical=True)
            if page.heads:
                trace.samples["probes"] += 1
                available = await available_candidates(app, page, pending_only=True)
                if available.heads:
                    trace.samples["loads"] += 1
                    return available

                last = page.heads[-1][0]
                if page.through is not None and last < page.through:
                    trace.samples["skips"] += 1
                    selector.cursor = InboxCandidateCursor(
                        after=last, through=page.through
                    )
                    return available

            selector.reset()
            trace.samples["idle"] += 1
            idle_since = monotonic()
            return None
        except Exception:
            trace.samples["refill_errors"] += 1
            raise

    patch.setattr(InboxProcessor, "_search", refill)
