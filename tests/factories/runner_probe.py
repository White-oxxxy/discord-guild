import asyncio
from collections import Counter
from dataclasses import dataclass, field, replace
from time import perf_counter
from traceback import walk_tb
from unittest.mock import patch
from uuid import UUID

from src.bootstrap.commands import InboxRunner
from src.infra.adapters.circuit_breaker.breaker import CircuitBreakerSkipped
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
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
)
from src.infra.adapters.transactional_manager.retry import is_serialization_conflict
from src.infra.config_loader import load_config
from tests.factories.barrier_inbox import BarrierInboxAdapter, barrier_processor
from tests.factories.claim_limit import ClaimWait, limited_processor
from tests.factories.page_isolation import PageMode, PageProcessor, page_sessions
from tests.factories.retry_diagnostics import RetryDiagnostics


def conflict_stage(error: Exception) -> str:
    if isinstance(error, TransactionalManagerCommitException):
        return "commit"

    stage = "other"
    for frame, _ in walk_tb(error.__traceback__):
        name = frame.f_code.co_name
        if name == "check_barriers":
            return "exists"
        if name == "read_page" and frame.f_code.co_filename.endswith(
            "candidate_reader.py"
        ):
            return "select"

        if name in {
            "try_first",
            "_claim_by_id",
            "acquire",
            "_finish",
            "mark_as_processed",
            "_process_delivery",
            "_lock_delivery",
        }:
            stage = name
        elif name == "claim" and frame.f_code.co_filename.endswith("guild_barrier.py"):
            stage = "eligible_head"

    return stage


@dataclass(
    slots=True,
    kw_only=True,
)
class RunnerProbe:
    workers: int = 2
    mode: PageMode = PageMode.SHARED
    limits: dict[str, ClaimWait] = field(default_factory=dict)
    skipped_polls: int = 0
    diagnostics: RetryDiagnostics = field(default_factory=RetryDiagnostics)
    stages: Counter[str] = field(default_factory=Counter)
    recoveries: list[tuple[str, float]] = field(default_factory=list)
    overlaps: int = 0
    active: dict[str, UUID] = field(default_factory=dict)
    collided: set[str] = field(default_factory=set)

    def conflict(self, worker: str, error: Exception) -> None:
        stage = conflict_stage(error)
        self.stages[stage] += 1
        self.diagnostics.record(stage, error)

        if worker in self.collided:
            self.overlaps += 1

        self.clear(worker)

    def clear(self, worker: str) -> None:
        self.active.pop(worker, None)
        self.collided.discard(worker)

    async def listen(
        self,
        runners: list[InboxRunner],
        count: int,
        slots: asyncio.Semaphore,
        ready: asyncio.Barrier,
        claims: list[float],
        commits: list[float],
        processed: set[UUID],
    ) -> None:
        settings = load_config(InboxSettings, "inbox", path="./config/config.toml")
        original = ResilientInboxProcessor.process_next
        claim = BarrierInboxAdapter._claim_by_id
        errors: list[Exception] = []
        stops = {f"worker{i}": asyncio.Event() for i in range(self.workers)}
        sessions = {
            name: await page_sessions(runners[i].app, self.mode)
            for i, name in enumerate(stops)
        }
        totals: Counter[str] = Counter()
        starts: dict[str, float] = {}
        failed: dict[str, list[float]] = {name: [] for name in stops}

        async def track(
            adapter: BarrierInboxAdapter,
            identity: UUID,
            subscription: InboxSubscription,
        ) -> BaseIntegrationEvent | None:
            task = asyncio.current_task()
            assert task is not None
            name = task.get_name()
            self.clear(name)

            for other, candidate in self.active.items():
                if candidate == identity:
                    self.collided.update((name, other))

            self.active[name] = identity
            result = await claim(adapter, identity, subscription)
            if result is None:
                self.clear(name)

            return result

        async def poll(
            handler: ResilientInboxProcessor[InboxProcessor], *, delay_ms: int
        ) -> MessageStatus | DeferralOutcome | CircuitBreakerSkipped | None:
            task = asyncio.current_task()
            assert task is not None
            name = task.get_name()
            starts.setdefault(name, perf_counter())
            captured: list[tuple[UUID, float]] = []

            async def capture(event: BaseIntegrationEvent) -> None:
                captured.append((event.event_id, perf_counter()))

            try:
                wait = self.limits.get(name)
                base = barrier_processor(
                    handler._processor, candidate_key=wait is not None
                )
                processor = PageProcessor.from_processor(
                    replace(base, _handle=capture), sessions[name]
                )
                before = wait.skips if wait is not None else 0
                if wait is not None:
                    processor = limited_processor(processor, wait)

                result = await original(
                    replace(handler, _processor=processor),
                    delay_ms=delay_ms,
                )
                done = perf_counter()

                if result is None and wait is not None and wait.skips > before:
                    self.skipped_polls += 1

                if result is None or isinstance(result, CircuitBreakerSkipped):
                    return result

                assert result is MessageStatus.PROCESSED
                identity, claimed = captured[-1]
                assert identity not in processed
                processed.add(identity)
                claims.append((claimed - starts.pop(name)) * 1000)
                commits.append((done - claimed) * 1000)
                for timestamp in failed[name]:
                    self.recoveries.append((name, (done - timestamp) * 1000))

                failed[name].clear()
                totals[name] += 1
                slots.release()

                if totals[name] == count // self.workers:
                    stops[name].set()

                return result

            except Exception as error:
                if is_serialization_conflict(error):
                    failed[name].append(perf_counter())
                else:
                    errors.append(error)
                    for stop in stops.values():
                        stop.set()
                raise
            finally:
                self.clear(name)

        async def consume(runner: InboxRunner, stop: asyncio.Event) -> None:
            await ready.wait()
            await replace(runner, settings=settings)._listen(
                ResilientInboxProcessor[InboxProcessor], stop
            )

        assert count % self.workers == 0
        with (
            patch.object(BarrierInboxAdapter, "_claim_by_id", track),
            patch.object(ResilientInboxProcessor, "process_next", poll),
        ):
            async with asyncio.TaskGroup() as tasks:
                for i, (name, stop) in enumerate(stops.items()):
                    tasks.create_task(consume(runners[i], stop), name=name)

        if errors:
            raise errors[0]

        assert all(ms >= settings.error_interval_ms for _, ms in self.recoveries)
