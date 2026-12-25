import asyncio
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from time import perf_counter
from unittest.mock import patch

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.adapters import candidate_reader
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from tests.factories.barrier_inbox import barrier_processor, filtered_heads
from tests.factories.guild_barrier import GuildBarrierProbe
from tests.ioc.database import engine_provider, inbox_settings


@dataclass(
    slots=True,
    kw_only=True,
)
class PageRace:
    stop: asyncio.Event = field(default_factory=asyncio.Event)
    statements: int = 0
    pauses: int = 0
    completed: int = 0
    started: float = 0
    elapsed: float = 0

    def count(self, *args: object) -> None:
        if not self.stop.is_set():
            self.statements += 1


@asynccontextmanager
async def page_workers(
    engine: AsyncEngine, session: AsyncSession, policy: str
) -> AsyncIterator[list[InboxRunner]]:
    async with AsyncExitStack() as stack:
        runners: list[InboxRunner] = []
        settings = replace(inbox_settings(), idle_interval_ms=500)
        assert (settings.candidate_batch_size, settings.max_candidate_batches) == (
            16,
            8,
        )

        for _ in range(2):
            pool = create_async_engine(engine.url)
            stack.push_async_callback(pool.dispose)
            app = await stack.enter_async_context(
                create_container(engine_provider(pool))
            )
            runners.append(InboxRunner(app=app, settings=settings))

        if policy == "filter":
            probe = GuildBarrierProbe(session=session)
            stack.enter_context(
                patch.object(candidate_reader, "_heads", partial(filtered_heads, probe))
            )

        yield runners


@asynccontextmanager
async def race(
    runners: list[InboxRunner], policy: str, *, max_completed: int = 1
) -> AsyncIterator[PageRace]:
    sample = PageRace()
    original = ResilientInboxProcessor.process_next
    errors: list[Exception] = []
    ready = asyncio.Barrier(len(runners))

    async def poll(
        self: ResilientInboxProcessor[InboxProcessor], *, delay_ms: int
    ) -> MessageStatus | None:
        processor = barrier_processor(self._processor)
        handler = replace(self, _processor=processor)
        selector = processor.selector
        before = selector.cursor

        try:
            result = await original(handler, delay_ms=delay_ms)
            cursor = selector.cursor

            if (
                policy == "continue_once"
                and result is None
                and cursor is not None
                and cursor.after is not None
                and cursor != before
                and not sample.stop.is_set()
            ):
                result = await original(handler, delay_ms=delay_ms)

            if result is MessageStatus.PROCESSED:
                sample.completed += 1
                if sample.completed == 1:
                    sample.elapsed = perf_counter() - sample.started
                sample.stop.set()
            else:
                assert result is None
                if not sample.stop.is_set():
                    sample.pauses += 1
            return result
        except Exception as error:
            errors.append(error)
            sample.stop.set()
            raise

    async def listen(runner: InboxRunner) -> None:
        await ready.wait()
        await runner._listen(ResilientInboxProcessor[InboxProcessor], sample.stop)

    async with AsyncExitStack() as stack:
        for runner in runners:
            selectors = await runner.app.get(InboxSelectors)
            selectors.command.reset()
            pool = await runner.app.get(AsyncEngine)
            event.listen(pool.sync_engine, "before_cursor_execute", sample.count)
            stack.callback(
                event.remove, pool.sync_engine, "before_cursor_execute", sample.count
            )

        stack.enter_context(patch.object(ResilientInboxProcessor, "process_next", poll))
        async with asyncio.timeout(60), asyncio.TaskGroup() as group:
            sample.started = perf_counter()
            for runner in runners:
                group.create_task(listen(runner))

            try:
                yield sample
                await sample.stop.wait()
            finally:
                sample.stop.set()

        if errors:
            raise errors[0]

        assert 1 <= sample.completed <= max_completed
