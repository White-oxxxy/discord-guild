import re
from collections import deque
from collections.abc import Iterator
from time import monotonic

import pytest
from sqlalchemy import event
from sqlalchemy.engine import ExceptionContext
from sqlalchemy.ext.asyncio import AsyncEngine

CASES = {
    "test_new_position_during_completion",
    "test_busy_checkpoints_are_skipped_until_next_sweep",
    "test_member_order_across_aggregates",
    "test_page_change",
    "test_locked_permitted_head_does_not_block_another_guild",
    "test_fast_claims_yield_to_other_groups",
    "test_query_timeouts_do_not_starve_other_partitions",
    "test_late_update_before_deletion_requires_known_role_state",
    "test_retry_after_rollback_of_completion",
    "test_rejection_rolls_back_role_savepoint",
    "test_serialization_failure_replays_inbox_and_rolls_back_writes",
}
TABLE = re.compile(r"\b(?:FROM|UPDATE|INTO)\s+([a-z_]+)", re.IGNORECASE)


class ClaimTrace:
    def __init__(self) -> None:
        self.origin = monotonic()
        self.started: dict[int, float] = {}
        self.calls: deque[str] = deque(maxlen=48)

    def begin(
        self,
        connection: object,
        cursor: object,
        statement: str,
        parameters: object,
        context: object,
        many: bool,
    ) -> None:
        self.started[id(context)] = monotonic()

    def complete(
        self,
        connection: object,
        cursor: object,
        statement: str,
        parameters: object,
        context: object,
        many: bool,
    ) -> None:
        count = getattr(cursor, "rowcount", None)
        self._record(context, statement, f"rows={count}")

    def failed(self, failure: ExceptionContext) -> None:
        state = getattr(failure.original_exception, "sqlstate", None)
        self._record(
            failure.execution_context, failure.statement or "", f"state={state}"
        )

    def _record(self, context: object, statement: str, outcome: str) -> None:
        start = self.started.pop(id(context), None)

        if start is None:
            return

        elapsed = (monotonic() - start) * 1000
        locking = "SKIP LOCKED" in statement

        if not locking and elapsed < 50 and outcome.startswith("rows="):
            return

        match = TABLE.search(statement)
        table = match.group(1) if match else "other"
        lock = "skip_locked" if locking else "ordinary"
        offset = (start - self.origin) * 1000
        self.calls.append(f"at={offset:.2f} {table} {lock} {outcome} ms={elapsed:.2f}")


@pytest.hookimpl(wrapper=True)
def pytest_runtest_call(item: pytest.Item) -> Iterator[None]:
    if not isinstance(item, pytest.Function) or item.originalname not in CASES:
        yield
        return

    engine = item.funcargs.get("migration_engine")

    if not isinstance(engine, AsyncEngine):
        yield
        return

    trace = ClaimTrace()
    listeners = (
        ("before_cursor_execute", trace.begin),
        ("after_cursor_execute", trace.complete),
        ("handle_error", trace.failed),
    )

    try:
        for name, listener in listeners:
            event.listen(engine.sync_engine, name, listener)

        yield
    finally:
        for name, listener in listeners:
            if event.contains(engine.sync_engine, name, listener):
                event.remove(engine.sync_engine, name, listener)

        item.user_properties.append(("claim_trace", " | ".join(trace.calls)))
