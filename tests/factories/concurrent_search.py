import asyncio
from collections import Counter
from dataclasses import replace
from datetime import timedelta
from math import ceil
from statistics import median
from time import perf_counter
from unittest.mock import patch
from uuid import UUID

from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.commands import InboxRunner
from src.domain.uuid7 import uuid7_native
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager import retry
from src.infra.adapters.transactional_manager.exception import (
    TransactionalManagerCommitException,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import prepare_progress
from tests.factories.barrier_inbox import barrier_processor
from tests.factories.barrier_queue import add_barriers
from tests.factories.depth_search import PageQuery
from tests.factories.observations import member_update
from tests.factories.page_search import page_search
from tests.factories.page_workers import page_workers
from tests.factories.runner_probe import RunnerProbe

COMMAND = InboxSubscription.COMMAND
EVIDENCE = InboxSubscription.EVIDENCE


def latency(name: str, values: list[float]) -> str:
    p95 = sorted(values)[ceil(len(values) * 0.95) - 1]
    p99 = sorted(values)[ceil(len(values) * 0.99) - 1]
    return (
        f"{name}_p50={median(values):.2f} {name}_p95={p95:.2f} "
        f"{name}_p99={p99:.2f} {name}_max={max(values):.2f}"
    )


async def compare_workers(
    scope: AsyncContainer,
    engine: AsyncEngine,
    template: GuildMemberObservedIntegrationEvent,
    query: PageQuery,
    *,
    groups: int,
    depth: int,
    blocked: int,
    count: int,
    probe: RunnerProbe | None = None,
    accessible: bool = False,
    writer: bool = True,
    drain: bool = False,
) -> set[UUID]:
    await prepare_progress(engine)
    await add_barriers(engine, 1, blocked)
    session = await scope.get(AsyncSession)
    inbox = await scope.get(Inbox)
    assert isinstance(inbox, SQLAlchemyInboxAdapter)
    convertor = inbox._model_message_convertor

    def observation(index: int) -> GuildMemberObservedIntegrationEvent:
        guild = index % groups + 1
        position = 101 + index // groups
        if accessible and index >= initial:
            cycle, offset = divmod(index - initial, groups - blocked)
            guild = blocked + offset + 1
            position = 101 + depth + cycle

        return replace(
            member_update(template),
            action="add",
            guild_id=str(guild),
            user_id=str(index + 10000),
            source_key=f"session-1:{index + 1}",
            stream_position=position,
            accurate_at=template.observed_at + timedelta(seconds=index + 1),
            roles=template.roles,
            joined_at=template.observed_at,
        )

    target = count
    if drain:
        assert writer and accessible and probe is not None
        target += (groups - blocked) * depth

    initial = groups * depth
    for start in range(0, initial, 256):
        async with session.begin():
            messages = [
                inbox._events.to_message(observation(i), subscription=COMMAND)
                for i in range(start, min(initial, start + 256))
            ]
            session.add_all(convertor.to_orm(item) for item in messages)
            await session.flush()

            for item in messages:
                evidence = replace(item, id=uuid7_native(), subscription=EVIDENCE)
                session.add_all(
                    [convertor.to_delivery(item), convertor.to_delivery(evidence)]
                )

    claims: list[float] = []
    commits: list[float] = []
    writes: list[float] = []
    processed: set[UUID] = set()
    retries: Counter[str] = Counter()
    classify = retry.is_serialization_conflict
    workers = 2 if probe is None else probe.workers
    ready = asyncio.Barrier(workers + int(writer))
    slots = asyncio.Semaphore(8)

    def conflict(error: Exception) -> bool:
        result = classify(error)
        if result:
            task = asyncio.current_task()
            assert task is not None
            retries[task.get_name()] += 1
            if probe is not None and task.get_name() != "writer":
                probe.conflict(task.get_name(), error)
        return result

    async def write() -> None:
        policy = retry.TransactionRetry()

        async def store(item: GuildMemberObservedIntegrationEvent) -> None:
            async with session.begin():
                await inbox.add(item, subscription=COMMAND)

        await ready.wait()
        for index in range(initial, initial + count):
            await slots.acquire()
            item = observation(index)
            before = perf_counter()
            await policy.run(lambda event=item: store(event))
            writes.append((perf_counter() - before) * 1000)

    exhausted = 0

    async def consume(runner: InboxRunner) -> None:
        nonlocal exhausted
        captured: list[tuple[UUID, float]] = []

        async def capture(event: BaseIntegrationEvent) -> None:
            captured.append((event.event_id, perf_counter()))

        await ready.wait()
        for _ in range(count // 2):
            before = perf_counter()
            failures = 0

            while True:
                async with runner.app() as request:
                    processor = barrier_processor(await request.get(InboxProcessor))
                    worker = replace(processor, _handle=capture)
                    captured.clear()

                    try:
                        status = await worker.process_next()
                    except (DBAPIError, TransactionalManagerCommitException) as error:
                        if not classify(error):
                            raise

                        exhausted += 1
                        failures += 1
                        if failures > 3:
                            raise

                        status = None
                    else:
                        if status is not None:
                            done = perf_counter()
                            break

                await asyncio.sleep(0.05 if failures else 0.001)

            assert status is MessageStatus.PROCESSED
            identity, claimed = captured[-1]
            assert identity not in processed
            processed.add(identity)
            claims.append((claimed - before) * 1000)
            commits.append((done - claimed) * 1000)
            slots.release()

    async with page_workers(engine, session, "baseline") as runners:
        with (
            page_search(
                "preflight",
                query=query,
                diagnostics=probe.diagnostics if probe else None,
            ),
            patch.object(retry, "is_serialization_conflict", conflict),
        ):
            started = perf_counter()
            async with asyncio.timeout(180), asyncio.TaskGroup() as tasks:
                if writer:
                    tasks.create_task(write(), name="writer")
                if probe is None:
                    for i, runner in enumerate(runners):
                        tasks.create_task(consume(runner), name=f"worker{i}")
                else:
                    tasks.create_task(
                        probe.listen(
                            runners, target, slots, ready, claims, commits, processed
                        )
                    )
            elapsed = perf_counter() - started

    row = InboxDeliveryModel
    async with session.begin():
        rows = (
            await session.execute(
                select(row.event_id, row.queue_key, row.subscription, row.status)
            )
        ).all()

        if drain:
            deferred = await session.scalar(
                select(row.id)
                .where((row.failure_count != 0) | row.next_attempt_at.is_not(None))
                .limit(1)
            )
            assert deferred is None

    assert len(writes) == (count if writer else 0)
    assert len(rows) == 2 * (initial + len(writes))
    assert len(processed) == target
    if drain:
        assert processed == {
            r.event_id
            for r in rows
            if r.subscription == COMMAND and int(r.queue_key) > blocked
        }

    for identity, key, subscription, status in rows:
        if subscription == COMMAND and identity in processed:
            assert int(key) > blocked
            assert status == MessageStatus.PROCESSED
        else:
            assert status == MessageStatus.PENDING

    assert {
        r.event_id for r in rows if r.status == MessageStatus.PROCESSED
    } == processed
    details = ""
    if probe is not None:
        exhausted = len(probe.recoveries)
        stages = ",".join(
            f"{key}:{value}" for key, value in sorted(probe.stages.items())
        )
        pauses = ",".join(f"{name}:{ms:.1f}" for name, ms in probe.recoveries)
        progress = Counter(
            r.queue_key for r in rows if r.status == MessageStatus.PROCESSED
        )
        diagnostics = probe.diagnostics
        assert diagnostics.causes.total() == retries.total() - retries["writer"]
        assert diagnostics.attempts["exists"] == (
            diagnostics.attempts["select"] + probe.stages["exists"]
        )
        causes = ",".join(
            f"{key}:{value}" for key, value in sorted(diagnostics.causes.items())
        )
        assert diagnostics.attempts["select"] == (
            diagnostics.attempts["after_first"] + diagnostics.attempts["page_only"]
        )
        details = (
            f" mode={probe.mode} direct_n={diagnostics.attempts['after_first']} "
            f"page_n={diagnostics.attempts['page_only']}"
            f" writer={int(writer)} causes={causes or '-'} "
            f"exists_n={diagnostics.attempts['exists']} select_n={diagnostics.attempts['select']}"
            f" workers={probe.workers} accessible={int(accessible)} "
            f"groups_served={len(progress)} stages={stages or '-'} "
            f"overlap={probe.overlaps} recovery_ms={pauses or '-'}"
        )

    rate = "pairs_s" if writer else "processed_s"
    if drain:
        rate = "processed_s"
        details += f" writes={len(writes)}"

    write_times = latency("write", writes) if writer else "writes=0"
    print(
        f"\nphase=concurrent query={query} depth={depth} blocked={blocked} n={target} "
        f"{rate}={target / elapsed:.2f} {latency('claim', claims)} "
        f"{latency('finish', commits)} {write_times} "
        f"exhausted={exhausted} worker_40001={retries.total() - retries['writer']} writer_40001={retries['writer']}{details}",
        flush=True,
    )

    return processed
