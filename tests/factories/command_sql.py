import json
import os
import re
from collections import defaultdict
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from functools import wraps
from time import monotonic
from typing import Any
from unittest.mock import patch

from sqlalchemy import event
from sqlalchemy.engine import Engine

from src.application.command.member.confirm_member_presence.handler import (
    ConfirmMemberPresenceHandler,
)
from src.application.command.observation import ObservationHandler
from src.infra.adapters.event_bus import EventBusAdapter
from src.infra.adapters.event_store.adapter import SQLAlchemyEventStoreAdapter
from src.infra.adapters.event_store.reevaluation import MemberReevaluationQueue
from src.infra.adapters.event_store.sequences import EventSequences
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.observations.member.handler import MemberObservedHandler
from src.infra.projections.directory import DirectoryPositionProjection
from src.infra.projections.member_audit import MemberAuditProjection
from src.infra.projections.member_open_reconciliation import (
    MemberOpenReconciliationProjection,
)
from src.infra.projections.member_reconciliation import MemberReconciliationProjection
from src.infra.projections.member_role import ActiveMemberRoleProjection

STORE_SQL = os.getenv("GUILD_STORE_SQL") == "1"
TABLE = re.compile(r'\b(?:FROM|INTO|UPDATE)\s+"?([a-z_][a-z_0-9]*)', re.I)


def statement_key(statement: str) -> str:
    operation = statement.lstrip().split(None, 1)[0].upper()
    if operation not in {"INSERT", "SELECT", "UPDATE", "DELETE"}:
        return "control"
    table = TABLE.search(statement)
    name = table[1] if table else "unknown"
    if operation == "SELECT" and "EXISTS" in statement.upper():
        operation = "EXISTS"
    return f"{operation}.{name}"


class CommandTrace:
    def __init__(self) -> None:
        self.owner = "directory"
        self.calls: list[tuple[str, float]] = []
        self.phase = "other"
        self.last = monotonic()
        self.samples = defaultdict[str, list[float]](lambda: [0.0, 0.0, 0.0])

    def switch(self, phase: str) -> None:
        now = monotonic()
        self.samples[self.phase][0] += (now - self.last) * 1000
        self.last = now
        self.phase = phase


current = ContextVar[CommandTrace | None]("command_trace", default=None)


def aggregate_scope(method: str) -> Any:
    original = getattr(ObservationHandler, method)

    @wraps(original)
    async def measured(*args: Any, **kwargs: Any) -> Any:
        trace = current.get()
        if trace is None:
            return await original(*args, **kwargs)

        previous = trace.owner
        if method == "_load":
            aggregate_type = args[2] if len(args) > 2 else kwargs["aggregate_type"]
        else:
            aggregate_type = type(args[2] if len(args) > 2 else kwargs["aggregate"])

        trace.owner = aggregate_type.__name__
        try:
            return await original(*args, **kwargs)
        finally:
            trace.owner = previous

    return patch.object(ObservationHandler, method, measured)


def instrument(owner: type, method: str, phase: str) -> Any:
    original = getattr(owner, method)

    @wraps(original)
    async def measured(*args: Any, **kwargs: Any) -> Any:
        trace = current.get()
        if trace is None or trace.phase == "confirm":
            return await original(*args, **kwargs)

        parent = trace.phase
        trace.switch(phase)
        try:
            return await original(*args, **kwargs)
        finally:
            trace.switch(parent)

    return patch.object(owner, method, measured)


def before(
    conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, many: bool
) -> None:
    if current.get() is not None:
        context.guild_started = monotonic()


def after(
    conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, many: bool
) -> None:
    trace = current.get()
    if trace is not None:
        sample = trace.samples[trace.phase]
        sample[1] += 1
        duration = (monotonic() - context.guild_started) * 1000
        sample[2] += duration

        if STORE_SQL:
            label = f"{trace.owner}.{trace.phase}.{statement_key(statement)}"
            trace.calls.append((label, round(duration, 4)))


@contextmanager
def command_sql(enabled: bool) -> Iterator[None]:
    if not enabled:
        yield
        return

    store = SQLAlchemyEventStoreAdapter
    targets = [
        (DirectoryPositionProjection, "delivery_order", "order"),
        (DirectoryPositionProjection, "apply", "position"),
        (SQLAlchemyInboxAdapter, "requeue_waiting", "requeue"),
        (MemberObservedHandler, "handle", "member"),
        (ConfirmMemberPresenceHandler, "handle", "confirm"),
        (EventBusAdapter, "publish", "outbox"),
        (EventSequences, "append", "sequence"),
        (store, "open_stream", "stream"),
        (store, "save_batch", "write"),
    ]
    if os.getenv("GUILD_HANDLER_PROFILE") == "1":
        targets.extend(
            [
                (DirectoryPositionProjection, "_advance", "progress"),
                (EventSequences, "allocate", "allocate"),
                (MemberReevaluationQueue, "enqueue", "reevaluate"),
                (store, "_advance_batch", "versions"),
            ]
        )

    for method in (
        "find_stream",
        "has_observation",
        "get_current_agg_version",
        "load",
        "load_many",
    ):
        targets.append((store, method, "read"))
    for projection in (
        ActiveMemberRoleProjection,
        MemberAuditProjection,
        MemberOpenReconciliationProjection,
        MemberReconciliationProjection,
    ):
        targets.append((projection, "apply", "projection"))

    with ExitStack() as stack:
        if STORE_SQL:
            stack.enter_context(aggregate_scope("_load"))
            stack.enter_context(aggregate_scope("_save"))
        for owner, method, phase in targets:
            stack.enter_context(instrument(owner, method, phase))
        for name, listener in (
            ("before_cursor_execute", before),
            ("after_cursor_execute", after),
        ):
            event.listen(Engine, name, listener)
            stack.callback(event.remove, Engine, name, listener)
        yield


def report_sql(
    lines: list[str], series: int, rate: int, deferred: bool, origin: float
) -> None:
    if os.getenv("GUILD_HANDLER_PROFILE") == "1":
        completed = {}
        for line in lines:
            if line.startswith("stage command "):
                values = line.split()
                before, after, end = map(float, (values[6], values[7], values[9]))
                if end >= origin:
                    completed[end] = (after - before) * 1000
        assert len(completed) == rate * 24

        for line in lines:
            if not line.startswith("sql "):
                continue
            _, stamp, raw = line.split(maxsplit=2)
            if float(stamp) < origin:
                continue
            phases = json.loads(raw)
            measured = sum(sample[0] for sample in phases.values())
            assert abs(completed.pop(float(stamp)) - measured) < 1

        assert not completed

    if STORE_SQL:
        queries: dict[str, dict[str, list[float]]] = {
            "active": defaultdict(list),
            "drained": defaultdict(list),
        }
        samples = 0
        for line in lines:
            if not line.startswith("store "):
                continue
            _, stamp, raw = line.split(maxsplit=2)
            if float(stamp) < origin:
                continue
            samples += 1
            period = "active" if float(stamp) <= origin + 24 else "drained"
            for label, duration in json.loads(raw):
                queries[period][label].append(duration)
        assert samples == rate * 24
        print(
            f"phase=store series={series} ms="
            + json.dumps(queries, separators=(",", ":")),
            flush=True,
        )

    active = []
    drained = []
    for line in lines:
        if not line.startswith("sql "):
            continue
        _, stamp, raw = line.split(maxsplit=2)
        if float(stamp) < origin:
            continue
        (active if float(stamp) <= origin + 24 else drained).append(json.loads(raw))
    assert len(active) + len(drained) == rate * 24
    print(
        "phase=sql "
        + json.dumps(
            dict(
                series=series,
                rate=rate,
                deferred=deferred,
                active=active,
                drained=drained,
            ),
            separators=(",", ":"),
        ),
        flush=True,
    )
