import asyncio
import logging
import signal
import sys
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from time import monotonic, process_time
from unittest.mock import patch

from sqlalchemy import event, func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.message import DeferralOutcome, MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import (
    InboxPollResult,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.inbox_deferral import (
    FastHandlerFailure,
    reclaim_policy,
)


async def run(deadline: Path, mode: str) -> None:
    logging.disable(logging.ERROR)
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    process = InboxProcessor.process_next
    defer = InboxProcessor._defer
    update = SQLAlchemyInboxAdapter.defer_selected
    attempts: dict[str, str] = {}
    stamps: dict[str, str] = {}
    scenario, _, policy = mode.rpartition("-")
    fast = scenario in {"instant", "handoff"}
    repeated = policy in {"pause", "continue", "guarded"}
    coordinate = repeated and scenario != "instant"
    queries = empty = 0

    def count(*args: object) -> None:
        nonlocal queries
        queries += 1

    async def observe(
        processor: InboxProcessor,
    ) -> InboxPollResult:
        nonlocal empty
        selected = ""

        async def handle(message: BaseIntegrationEvent) -> None:
            nonlocal selected
            selected = str(message.event_id)

            if selected not in identities or monotonic() >= until:
                return

            adapter = processor._inbox
            assert isinstance(adapter, SQLAlchemyInboxAdapter)
            assert processor.subscription.value not in attempts
            attempts[processor.subscription.value] = selected
            print(
                processor.subscription.value,
                "attempt",
                selected,
                monotonic(),
                flush=True,
            )
            if fast and not coordinate:
                raise FastHandlerFailure()

            if coordinate:
                marker = deadline.parent / f"{processor.subscription.value}-{selected}"
                stamp = str(monotonic())
                stamps[processor.subscription.value] = stamp
                marker.write_text(stamp)

            if fast:
                await asyncio.sleep(0.04)
                raise FastHandlerFailure()

            async with asyncio.timeout(2 if repeated else None):
                await adapter._session.execute(text("SELECT pg_sleep(20)"))

        status = await process(replace(processor, _handle=handle))

        if status is None:
            empty += 1

            if fast:
                print(
                    processor.subscription.value, "idle", "-", monotonic(), flush=True
                )

        if status == MessageStatus.PROCESSED:
            print(
                processor.subscription.value, "done", selected, monotonic(), flush=True
            )

        return status

    async def defer_selected(
        adapter: SQLAlchemyInboxAdapter,
        *,
        delay_ms: int,
        error_code: str,
        count_failure: bool = True,
    ) -> DeferralOutcome:
        async with asyncio.timeout(0.25 if mode == "bounded" else None):
            return await update(
                adapter,
                delay_ms=delay_ms,
                error_code=error_code,
                count_failure=count_failure,
            )

    async def save(
        processor: InboxProcessor, *, delay_ms: int, code: str, timeout: bool
    ) -> DeferralOutcome:
        selected = attempts.pop(processor.subscription.value, "unknown")

        if coordinate and selected != "unknown":
            marker = deadline.parent / f"{processor.subscription.value}-{selected}"
            stamp = stamps.pop(processor.subscription.value)
            wait_until = min(until, monotonic() + 1.25)

            while monotonic() < wait_until and marker.read_text() == stamp:
                await asyncio.sleep(0.01)

        print(processor.subscription.value, "saving", selected, monotonic(), flush=True)

        adapter = processor._inbox
        assert isinstance(adapter, SQLAlchemyInboxAdapter)

        try:
            outcome = await defer(
                processor, delay_ms=delay_ms, code=code, timeout=timeout
            )
        except Exception as error:
            print(
                processor.subscription.value,
                f"error_{type(error).__name__}",
                selected,
                monotonic(),
                flush=True,
            )
            raise

        print(
            processor.subscription.value,
            outcome if timeout or code == FastHandlerFailure.__name__ else "unexpected",
            selected,
            monotonic(),
            flush=True,
        )

        if outcome is DeferralOutcome.SAVED and mode != "standard":
            assert adapter._selected is not None
            row = InboxDeliveryModel
            remaining = select(
                func.extract("epoch", row.next_attempt_at - func.now())
            ).where(row.id == adapter._selected[0])

            async with adapter._session.begin():
                seconds = await adapter._session.scalar(remaining)

            print(
                processor.subscription.value,
                "remaining" if seconds is not None else "cleared",
                selected,
                seconds if seconds is not None else monotonic(),
                flush=True,
            )

        return outcome

    async with create_container() as app:
        runner = InboxRunner(app=app, settings=await app.get(InboxSettings))

        async with app() as request:
            await (await request.get(AsyncSession)).execute(text("SELECT 1"))

        print("ready", flush=True)

        while not deadline.exists():
            if stop.is_set():
                return
            await asyncio.sleep(0.02)

        end, *identities = deadline.read_text().split()
        until = float(end)

        started = process_time()
        engine = (await app.get(AsyncEngine)).sync_engine
        if repeated:
            event.listen(engine, "before_cursor_execute", count)

        with (
            patch.object(SQLAlchemyInboxAdapter, "_lock_delivery", return_value=True)
            if mode in {"baseline", "bounded"}
            else nullcontext(),
            reclaim_policy(policy),
            patch.object(SQLAlchemyInboxAdapter, "defer_selected", defer_selected),
            patch.object(InboxProcessor, "process_next", observe),
            patch.object(InboxProcessor, "_defer", save),
        ):
            await runner.run(stop)

        if repeated:
            event.remove(engine, "before_cursor_execute", count)
            print("stats", "totals", empty, queries, flush=True)
            print("cpu", "seconds", 0, process_time() - started, flush=True)


if __name__ == "__main__":
    asyncio.run(run(Path(sys.argv[1]), sys.argv[2]))
