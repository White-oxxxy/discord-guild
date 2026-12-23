import asyncio
import logging
import signal
import sys
from contextvars import ContextVar
from time import monotonic
from unittest.mock import patch
from uuid import UUID

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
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


async def run(rounds: int) -> None:
    logging.disable(logging.CRITICAL)
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    selected = ContextVar[tuple[UUID, float]]("selected")
    attempts = ContextVar[int]("attempts")
    process = InboxProcessor._process_event
    attempt = InboxProcessor._process_next
    poll = ResilientInboxProcessor.process_next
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
        return await process(processor, item)

    async def count(processor: InboxProcessor) -> MessageStatus | None:
        attempts.set(attempts.get() + 1)
        return await attempt(processor)

    async def measure(
        handler: ResilientInboxProcessor[InboxProcessor], *, delay_ms: int
    ) -> MessageStatus | DeferralOutcome | CircuitBreakerSkipped | None:
        nonlocal peak
        attempts.set(0)
        start = monotonic()
        processor = handler._processor
        sub = processor.subscription.value
        try:
            status = await poll(handler, delay_ms=delay_ms)
        except Exception as error:
            print("error", sub, type(error).__name__, attempts.get(), flush=True)
            raise

        end = monotonic()
        peak = max(peak, len(processor.selector.buffer._heads))
        if status == MessageStatus.PROCESSED:
            identity, entered = selected.get()
            print("done", sub, identity, entered, end, attempts.get(), flush=True)
        elif status is None:
            print("empty", sub, start, end, attempts.get(), flush=True)
        else:
            print("other", sub, status, flush=True)

        return status

    with (
        patch.object(SQLAlchemyInboxAdapter, "_claim_by_id", probe),
        patch.object(InboxProcessor, "_process_event", record),
        patch.object(InboxProcessor, "_process_next", count),
        patch.object(ResilientInboxProcessor, "process_next", measure),
    ):
        async with create_container(process="commands") as app:
            settings = await app.get(InboxSettings)
            assert settings.max_candidate_rounds == rounds
            assert settings.idle_interval_ms == 500
            selectors = await app.get(InboxSelectors)
            print("ready", flush=True)
            await InboxRunner(app=app, settings=settings).run(stop)

        for selector in (selectors.command, selectors.evidence):
            assert not selector.buffer._heads and selector.cursor is None
            assert selector.processed == 0
        assert peak <= settings.candidate_batch_size
        print("peak", peak, flush=True)


if __name__ == "__main__":
    asyncio.run(run(int(sys.argv[1])))
