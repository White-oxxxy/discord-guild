import asyncio
import json
import logging
import os
import signal
import sys
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from decimal import Decimal
from time import monotonic
from typing import Any
from unittest.mock import patch
from uuid import UUID

from sqlalchemy import event as sql_event
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.application.command.member.observe_guild_member.handler import (
    ObserveGuildMemberCommandHandler,
)
from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.event.base import DomainEvent
from src.domain.event_store.base import SequenceEntry, StreamKey, StreamOpenResult
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.event_store.adapter import SQLAlchemyEventStoreAdapter
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.adapters.outbox import SQLAlchemyOutboxAdapter
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.inbox_outbox.settings import InboxSettings
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import is_serialization_conflict
from src.infra.db.availability import DatabaseFailureClassifier
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.projections.directory import DirectoryPositionProjection
from tests.factories.command_sql import (
    STORE_SQL,
    CommandTrace,
    command_sql,
    current,
    statement_key,
)
from tests.factories.inbox_search import combined_search
from tests.fixtures.search_latency import (
    SearchTiming,
    page_started,
    timing,
    trace_latency,
)


async def run(rounds: int) -> None:
    logging.disable(logging.CRITICAL)
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    selected = ContextVar[tuple[UUID, float]]("selected")
    attempts = ContextVar[int]("attempts")
    process = InboxProcessor._process_event
    attempt = InboxProcessor._process_next
    poll = ResilientInboxProcessor.process_next
    rates = os.getenv("GUILD_RATES") == "1"
    sql = os.getenv("GUILD_SQL_PHASES") == "1"
    diagnose = os.getenv("GUILD_TRACE_CONFLICTS") == "1"
    phase = ContextVar("phase", default="claim")
    delivery = ContextVar[UUID | None]("delivery", default=None)

    compare_search = os.getenv("GUILD_COMPARE_SEARCH") == "1"
    latency = os.getenv("GUILD_SEARCH_LATENCY") == "1"
    counts = ContextVar[Counter[str] | None]("counts", default=None)

    first_failure = ContextVar[tuple[str, str] | None]("first_failure", default=None)

    def capture_failure(context: Any) -> None:
        if first_failure.get() is not None:
            return

        sql = context.statement
        operation = statement_key(sql) if sql else phase.get()
        code = getattr(context.original_exception, "sqlstate", None) or "unknown"
        first_failure.set((operation, code))

    def cursor(
        connection: Connection,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        sample = counts.get()
        if sample is not None:
            sample["calls"] += 1
            if "DISTINCT ON" in statement and "inbox_deliveries" in statement:
                sample["pages"] += 1
                if latency:
                    page_started()

    def begin(connection: Connection) -> None:
        sample = counts.get()
        if sample is not None:
            sample["transactions"] += 1
        phase.set("claim")

    def commit(connection: Connection) -> None:
        phase.set("commit")

    @contextmanager
    def transaction_phases() -> Iterator[None]:
        if compare_search:
            sql_event.listen(Engine, "before_cursor_execute", cursor)
        sql_event.listen(Engine, "handle_error", capture_failure)
        sql_event.listen(Engine, "begin", begin)
        sql_event.listen(Engine, "commit", commit)
        try:
            yield
        finally:
            if compare_search:
                sql_event.remove(Engine, "before_cursor_execute", cursor)
            sql_event.remove(Engine, "commit", commit)
            sql_event.remove(Engine, "begin", begin)
            sql_event.remove(Engine, "handle_error", capture_failure)

    trace_result = ContextVar[CommandTrace]("trace_result")
    evidence = asyncio.Event()
    evidence.set()
    if sql or diagnose:
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGUSR1, evidence.clear)
        loop.add_signal_handler(signal.SIGUSR2, evidence.set)
    last_empty = ContextVar[float]("last_empty", default=0.0)
    final_start = ContextVar[float]("final_start")
    handled = ContextVar[tuple[float, float]]("handled")
    finished = ContextVar[float]("finished")
    peak = 0
    claim = SQLAlchemyInboxAdapter._claim_by_id

    async def probe(
        adapter: SQLAlchemyInboxAdapter, identity: UUID, subscription: InboxSubscription
    ) -> BaseIntegrationEvent | None:
        start = monotonic()
        print("probe", subscription.value, identity, start, flush=True)
        result = await claim(adapter, identity, subscription)
        if result is None:
            print("miss", subscription.value, identity, start, monotonic(), flush=True)
        return result

    async def record(
        processor: InboxProcessor, item: BaseIntegrationEvent
    ) -> MessageStatus:
        selected.set((item.event_id, monotonic()))
        if diagnose:
            delivery.set(item.event_id)
            phase.set("handle")
        if not rates:
            return await process(processor, item)

        original = processor._handle

        async def timed(event: BaseIntegrationEvent) -> None:
            if sql and processor.subscription is InboxSubscription.COMMAND:
                trace = CommandTrace()
                token = current.set(trace)
                try:
                    start = trace.last = monotonic()
                    await original(event)
                    trace.switch("end")
                    handled.set((start, trace.last))
                    trace_result.set(trace)
                finally:
                    current.reset(token)
            else:
                start = monotonic()
                await original(event)
                handled.set((start, monotonic()))
            if diagnose:
                phase.set("finish")

        processor._handle = timed
        try:
            result = await process(processor, item)
            finished.set(monotonic())
            return result
        finally:
            processor._handle = original

    async def count(processor: InboxProcessor) -> MessageStatus | None:
        if latency and (sample := timing.get()) is not None:
            sample.missed_at = None
        if diagnose:
            first_failure.set(None)
            delivery.set(None)
            phase.set("claim")
        attempts.set(attempts.get() + 1)
        final_start.set(monotonic())
        try:
            return await attempt(processor)
        except Exception as error:
            if rates and is_serialization_conflict(error):
                if not diagnose:
                    print(
                        "conflict",
                        processor.subscription.value,
                        monotonic(),
                        flush=True,
                    )
                    raise
                operation = "none"
                if isinstance(error, DBAPIError) and error.statement:
                    operation = statement_key(error.statement)
                    sql_text = error.statement.lstrip().upper()
                    if (
                        operation == "EXISTS.inbox_deliveries"
                        and "DISTINCT ON" in sql_text
                    ):
                        operation = "candidate_page"
                    elif operation == "control":
                        operation = (
                            sql_text.split(None, 1)[0]
                            if sql_text.startswith(
                                ("SAVEPOINT ", "RELEASE ", "ROLLBACK ", "WITH ")
                            )
                            else "control"
                        )
                stamp = monotonic()
                original, state = first_failure.get() or ("unknown", "unknown")
                print(
                    "cause",
                    processor.subscription.value,
                    stamp,
                    original,
                    state,
                    operation,
                    flush=True,
                )
                print(
                    "conflict",
                    processor.subscription.value,
                    stamp,
                    phase.get(),
                    operation,
                    attempts.get(),
                    delivery.get(),
                    flush=True,
                )
            raise

    async def measure(
        handler: ResilientInboxProcessor[InboxProcessor], *, delay_ms: int
    ) -> MessageStatus | DeferralOutcome | CircuitBreakerSkipped | None:
        nonlocal peak
        attempts.set(0)
        start = monotonic()
        processor = handler._processor
        sub = processor.subscription.value
        if sub == "evidence" and not evidence.is_set():
            print("paused", flush=True)
            async with asyncio.timeout(240):
                await evidence.wait()
            start = monotonic()
        if rates and last_empty.get():
            print("pause", sub, last_empty.get(), start, flush=True)
            last_empty.set(0.0)

        if latency and sub == "command":
            timing.set(SearchTiming())
        if compare_search:
            counts.set(Counter())

        try:
            status = await poll(handler, delay_ms=delay_ms)
        except Exception as error:
            print(
                "error",
                sub,
                type(error).__name__,
                attempts.get(),
                DatabaseFailureClassifier.classify(error).value,
                monotonic(),
                flush=True,
            )
            raise
        finally:
            end = monotonic()
            if latency and (sample_time := timing.get()) is not None:
                timing.set(None)
                print(
                    "timing",
                    end,
                    json.dumps(
                        [
                            sample_time.slots,
                            sample_time.checkouts,
                            sample_time.commits,
                            sample_time.gaps,
                        ]
                    ),
                    flush=True,
                )
            if compare_search:
                sample = counts.get()
                assert sample is not None
                counts.set(None)
                print(
                    "search",
                    sub,
                    end,
                    sample["transactions"],
                    sample["calls"],
                    sample["pages"],
                    flush=True,
                )

        peak = max(peak, len(processor.selector.buffer._heads))
        if status == MessageStatus.PROCESSED:
            identity, entered = selected.get()
            if sql and sub == "command":
                trace = trace_result.get()
                samples = trace.samples
                if STORE_SQL:
                    assert len(trace.calls) == sum(
                        values[1] for values in samples.values()
                    )
                    print(
                        "store",
                        end,
                        json.dumps(trace.calls, separators=(",", ":")),
                        flush=True,
                    )
                print(
                    "sql",
                    end,
                    json.dumps(
                        {
                            name: [round(x, 4) for x in values]
                            for name, values in samples.items()
                        }
                    ),
                    flush=True,
                )
            if rates:
                print(
                    "stage",
                    sub,
                    identity,
                    start,
                    final_start.get(),
                    entered,
                    *handled.get(),
                    finished.get(),
                    end,
                    attempts.get(),
                    flush=True,
                )
            print("done", sub, identity, entered, end, attempts.get(), flush=True)
        elif status is None:
            last_empty.set(end)
            print("empty", sub, start, end, attempts.get(), flush=True)
        else:
            print("other", sub, status, flush=True)

        return status

    async def separate(
        adapter: SQLAlchemyOutboxAdapter, events: tuple[BaseIntegrationEvent, ...]
    ) -> None:
        for event in events:
            await adapter.add(event)

    open_stream = SQLAlchemyEventStoreAdapter.open_stream

    async def read_always(
        adapter: SQLAlchemyEventStoreAdapter, key: StreamKey
    ) -> StreamOpenResult:
        stream = await open_stream(adapter, key)
        return StreamOpenResult(aggregate_id=stream.aggregate_id, created=False)

    async def insert_first(
        projection: DirectoryPositionProjection, guild_id: str
    ) -> Decimal | None:
        progress = DirectoryProgressModel
        await projection._session.execute(
            insert(progress)
            .values(guild_id=guild_id, applied_position=0)
            .on_conflict_do_nothing()
        )
        return await projection._session.scalar(
            select(progress.applied_position)
            .where(progress.guild_id == guild_id)
            .with_for_update()
        )

    async def separate_saves(
        handler: ObserveGuildMemberCommandHandler,
        observation_id: UUID,
        member: GuildMemberAggregate,
        profile: DiscordProfileAggregate | None,
    ) -> tuple[list[DomainEvent], list[SequenceEntry]]:
        if profile is not None:
            await handler._save(observation_id, profile)
        return await handler._save(observation_id, member)

    with (
        patch.object(DirectoryPositionProjection, "_lock_progress", insert_first)
        if "insert-first" in sys.argv
        else nullcontext(),
        patch.object(InboxProcessor, "_search", combined_search)
        if "combined-search" in sys.argv
        else nullcontext(),
        patch.object(ObserveGuildMemberCommandHandler, "_save_changes", separate_saves)
        if "separate-saves" in sys.argv
        else nullcontext(),
        patch.object(SQLAlchemyEventStoreAdapter, "open_stream", read_always)
        if "read-always" in sys.argv
        else nullcontext(),
        patch.object(SQLAlchemyOutboxAdapter, "add_many", separate)
        if "separate" in sys.argv
        else nullcontext(),
        transaction_phases() if diagnose else nullcontext(),
        command_sql(sql),
        patch.object(SQLAlchemyInboxAdapter, "_claim_by_id", probe),
        patch.object(InboxProcessor, "_process_event", record),
        patch.object(InboxProcessor, "_process_next", count),
        patch.object(ResilientInboxProcessor, "process_next", measure),
    ):
        async with create_container(process="commands") as app:
            settings = await app.get(InboxSettings)
            assert settings.max_candidate_rounds == rounds
            assert settings.idle_interval_ms == (
                100 if "short-idle" in sys.argv else 500
            )
            selectors = await app.get(InboxSelectors)
            print("ready", flush=True)
            with (
                trace_latency(await app.get(AsyncEngine)) if latency else nullcontext()
            ):
                await InboxRunner(app=app, settings=settings).run(stop)

        for selector in (selectors.command, selectors.evidence):
            assert not selector.buffer._heads and selector.cursor is None
            assert selector.processed == 0
        assert peak <= settings.candidate_batch_size
        print("peak", peak, flush=True)


if __name__ == "__main__":
    asyncio.run(run(int(sys.argv[1])))
