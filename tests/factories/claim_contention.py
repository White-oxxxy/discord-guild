import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from time import perf_counter
from unittest.mock import patch
from uuid import UUID

from dishka import AsyncContainer
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.inbox_outbox.candidate import InboxCandidatePage
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.processors.resilient import ResilientInboxProcessor
from src.infra.adapters.inbox_outbox.settings import InboxSettings
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.config_loader import load_config
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.settings import CockroachSettings
from tests.factories.barrier_guard import prepare_progress
from tests.factories.barrier_inbox import barrier_processor
from tests.factories.barrier_queue import add_barriers
from tests.factories.claim_limit import ClaimLimit, ClaimWait, limited_processor
from tests.factories.observations import member_update
from tests.factories.page_isolation import PageMode, PageProcessor, page_sessions
from tests.factories.page_search import page_search
from tests.ioc.database import engine_provider


async def cached_processor(
    request: AsyncContainer, *, expire: bool = False, candidate_key: bool = False
) -> PageProcessor:
    processor = PageProcessor.from_processor(
        barrier_processor(
            await request.get(InboxProcessor), candidate_key=candidate_key
        ),
        await page_sessions(request, PageMode.COMMITTED),
    )
    selector = processor.selector
    if not expire:
        selector.buffer.clock = lambda: 0.0

    selector.processed = selector.buffer.settings.max_consecutive_claims
    page = await processor._search()
    assert isinstance(page, InboxCandidatePage)
    assert [key.queue_key for _, key in page.heads] == ["11", "99"]
    selector.load(page)
    return processor


@dataclass(
    slots=True,
    kw_only=True,
)
class ClaimTrace:
    wait: ClaimWait = field(default_factory=ClaimWait)
    connects: int = 0
    invalidations: int = 0
    calls: int = 0
    started: float = 0
    current: str = ""
    longest: float = 0
    stage: str = ""
    timeouts: int = 0
    polls: int = 0
    elapsed: float = 0
    before_release: bool = False
    lookups: int = 0

    def connected(self, *args: object) -> None:
        self.connects += 1

    def invalidated(self, *args: object) -> None:
        self.invalidations += 1

    def before(
        self, connection: object, cursor: object, statement: str, *args: object
    ) -> None:
        self.calls += 1
        if statement.startswith("SELECT inbox_deliveries.queue_key"):
            self.current = "lookup"
            self.lookups += 1
        elif "SKIP LOCKED" in statement:
            self.current = "lock"
        elif statement.startswith("SELECT inbox_deliveries.id"):
            self.current = "eligible" if "JOIN inbox_messages" in statement else "head"
        else:
            self.current = "other"

        self.started = perf_counter()

    def finish(self, *args: object) -> None:
        if not self.current:
            return

        elapsed = (perf_counter() - self.started) * 1000
        if elapsed > self.longest:
            self.longest = elapsed
            self.stage = self.current

        self.current = ""


@asynccontextmanager
async def claim_runner(engine: AsyncEngine) -> AsyncIterator[InboxRunner]:
    settings = load_config(InboxSettings, "inbox", path="./config/config.toml")
    database = load_config(CockroachSettings, "cockroach", path="./config/config.toml")
    pool = CockroachEngineFactory(_settings=database).create(url=engine.url)
    try:
        async with create_container(engine_provider(pool)) as app:
            yield InboxRunner(app=app, settings=settings)
    finally:
        await pool.dispose()


async def run_peer(
    runner: InboxRunner, expected: UUID, trace: ClaimTrace, *, candidate_key: bool
) -> None:
    original = ResilientInboxProcessor.process_next
    stop = asyncio.Event()
    errors: list[Exception] = []
    sessions = await page_sessions(runner.app, PageMode.COMMITTED)
    pool = (await runner.app.get(AsyncEngine)).sync_engine

    async def record(item: BaseIntegrationEvent) -> None:
        assert item.event_id == expected

    async def poll(
        handler: ResilientInboxProcessor[InboxProcessor], *, delay_ms: int
    ) -> MessageStatus | DeferralOutcome | CircuitBreakerSkipped | None:
        trace.polls += 1
        base = barrier_processor(handler._processor, candidate_key=candidate_key)
        processor = PageProcessor.from_processor(
            replace(base, _handle=record), sessions
        )
        try:
            result = await original(
                replace(handler, _processor=limited_processor(processor, trace.wait)),
                delay_ms=delay_ms,
            )
            if result is MessageStatus.PROCESSED:
                trace.elapsed = (perf_counter() - started) * 1000
                stop.set()
            else:
                assert result is None

            return result
        except TimeoutError:
            trace.timeouts += 1
            raise
        except Exception as error:
            errors.append(error)
            stop.set()
            raise

    event.listen(pool, "connect", trace.connected)
    event.listen(pool, "invalidate", trace.invalidated)
    event.listen(pool, "before_cursor_execute", trace.before)
    event.listen(pool, "after_cursor_execute", trace.finish)
    event.listen(pool, "handle_error", trace.finish)
    try:
        with patch.object(ResilientInboxProcessor, "process_next", poll):
            started = perf_counter()
            await runner._listen(ResilientInboxProcessor[InboxProcessor], stop)
    finally:
        event.remove(pool, "connect", trace.connected)
        event.remove(pool, "invalidate", trace.invalidated)
        event.remove(pool, "before_cursor_execute", trace.before)
        event.remove(pool, "after_cursor_execute", trace.finish)
        event.remove(pool, "handle_error", trace.finish)

    if errors:
        raise errors[0]


async def measure_claim(
    scope: AsyncContainer,
    engine: AsyncEngine,
    first: GuildMemberObservedIntegrationEvent,
    *,
    hold_ms: int,
    candidate_key: bool,
    limit: ClaimLimit = ClaimLimit.DEFAULT,
) -> ClaimTrace:
    await prepare_progress(engine)
    await add_barriers(engine, 77, 77)
    session = await scope.get(AsyncSession)
    inbox = await scope.get(Inbox)
    other = replace(
        member_update(first), guild_id="99", user_id="88", stream_position=101
    )

    async with session.begin():
        for item in (first, other):
            await inbox.add(item, subscription=InboxSubscription.COMMAND)

    acquired = asyncio.Event()
    released = asyncio.Event()
    trace = ClaimTrace(wait=ClaimWait(mode=limit))

    async def hold(item: BaseIntegrationEvent) -> None:
        assert item.event_id == first.event_id
        acquired.set()
        await asyncio.sleep(hold_ms / 1000)
        released.set()

    with page_search("preflight"):
        async with claim_runner(engine) as runner:
            owner = await cached_processor(scope)
            owner._handle = hold
            async with runner.app() as request:
                peer = await cached_processor(
                    request, expire=True, candidate_key=candidate_key
                )

            async with (
                asyncio.timeout(hold_ms / 1000 + 25),
                asyncio.TaskGroup() as tasks,
            ):
                task = tasks.create_task(owner.process_next())
                await acquired.wait()
                assert peer.selector.first() is not None
                await run_peer(
                    runner, other.event_id, trace, candidate_key=candidate_key
                )
                trace.before_release = not released.is_set()

            assert task.result() is MessageStatus.PROCESSED

    row = InboxDeliveryModel
    async with session.begin():
        rows = await session.execute(
            select(row.status, row.failure_count, row.next_attempt_at).where(
                row.subscription == InboxSubscription.COMMAND
            )
        )
        assert rows.all() == [(MessageStatus.PROCESSED, 0, None)] * 2

    assert trace.elapsed > 0
    return trace
