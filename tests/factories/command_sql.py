import json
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
from src.infra.adapters.event_bus import EventBusAdapter
from src.infra.adapters.event_store.adapter import SQLAlchemyEventStoreAdapter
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


class CommandTrace:
    def __init__(self) -> None:
        self.phase = "other"
        self.last = monotonic()
        self.samples = defaultdict[str, list[float]](lambda: [0.0, 0.0, 0.0])

    def switch(self, phase: str) -> None:
        now = monotonic()
        self.samples[self.phase][0] += (now - self.last) * 1000
        self.last = now
        self.phase = phase


current = ContextVar[CommandTrace | None]("command_trace", default=None)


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
        sample[2] += (monotonic() - context.guild_started) * 1000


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
        (store, "get_or_create_stream", "stream"),
        (store, "save_batch", "write"),
    ]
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
