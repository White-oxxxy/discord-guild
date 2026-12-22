import asyncio
import os
import sys
from collections.abc import Iterator
from contextlib import nullcontext
from dataclasses import replace
from math import ceil
from pathlib import Path
from time import monotonic
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.observations import member_update
from tests.fixtures.sql_cluster import temporary_cluster

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load-timeouts"
)


CLUSTER = os.getenv("GUILD_TIMEOUT_CLUSTER") == "1"
CASES = [(1, delay) for delay in (2000, 5000, 10000, None)]

if CLUSTER:
    CASES = [(4, None), (3, 10000), (4, 10000)]

    @pytest.fixture(scope="session")
    def cockroach_url() -> Iterator[str]:
        with temporary_cluster() as cluster:
            yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


PROFILES = [(groups, delay, "standard", 4) for groups, delay in CASES]

COMPARISON = os.getenv("GUILD_COMPARE_DEFERRALS")

if CLUSTER and COMPARISON in {"1", "skip"}:
    variant = "skip" if COMPARISON == "skip" else "bounded"
    PROFILES = [
        (groups, 10000, mode, workers)
        for groups, workers in ((3, 4), (4, 4), (4, 5))
        for mode in (
            (variant, "baseline") if groups == workers else ("baseline", variant)
        )
    ]


FAILURES = CLUSTER and COMPARISON == "failures"
FAST = FAILURES or (CLUSTER and COMPARISON == "fast")
REPEATED = FAST or (CLUSTER and COMPARISON == "repeated")

if FAILURES:
    PROFILES = [(2, 10000, "instant-continue", 4)]
elif FAST:
    PROFILES = [
        (2, 10000, mode, 4)
        for mode in (
            "instant-pause",
            "instant-continue",
            "handoff-continue",
            "handoff-pause",
            "handoff-guarded",
        )
    ]
elif REPEATED:
    PROFILES = [
        (groups, 10000, mode, 4)
        for groups in (1, 2)
        for mode in (("pause", "continue") if groups == 1 else ("continue", "pause"))
    ]


def p95_ms(values: list[float]) -> float:
    return sorted(values)[ceil(len(values) * 0.95) - 1] * 1000


@pytest.mark.parametrize(("groups", "delay", "mode", "replicas"), PROFILES)
async def test_timeout_isolation(
    queue_request: AsyncContainer,
    config_path: Path,
    member_observed: GuildMemberObservedIntegrationEvent,
    groups: int,
    delay: int | None,
    mode: str,
    replicas: int,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)

    with config_path.open("a") as config:
        config.write(f"""
[inbox]
idle_interval_ms = 500
error_interval_ms = 2000
query_timeout_delay_ms = {delay or 10000}
shutdown_timeout_seconds = 15
""")

    deadline = config_path.with_name("deadline")
    workers: list[asyncio.subprocess.Process] = []
    rate = 10 if CLUSTER else 1
    if FAILURES:
        duration = 180
    elif FAST:
        duration = 20
    else:
        duration = 60 if REPEATED else 35

    rss: list[float] = []
    size = 0 if FAILURES else duration * rate
    heads = [
        replace(
            member_update(member_observed),
            guild_id=str(11 + index),
            joined_at=member_observed.observed_at,
        )
        for index in range(groups)
    ]
    followers = [
        replace(member_update(head), joined_at=head.joined_at) for head in heads
    ]
    blocked = [str(event.event_id) for event in heads + followers]
    submitted: dict[str, float] = {}
    writes: list[float] = []
    row = InboxDeliveryModel

    try:
        for _ in range(replicas):
            workers.append(
                await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "tests.factories.inbox_timeout_worker",
                    str(deadline),
                    mode,
                    stdout=asyncio.subprocess.PIPE,
                    limit=1024 * 1024,
                )
            )

        async with asyncio.timeout(30):
            for worker in workers:
                assert worker.stdout is not None
                assert await worker.stdout.readline() == b"ready\n"

        async with session.begin():
            for event in heads + followers:
                await inbox.add(event, subscription=InboxSubscription.COMMAND)

        start = monotonic()
        end = start + (duration if delay else 0)
        temp = deadline.with_suffix(".tmp")
        temp.write_text(" ".join([str(end), *blocked[:groups]]))
        temp.replace(deadline)

        async with asyncio.timeout(duration + 110 if FAILURES else 110):
            if FAILURES:
                pids = ",".join(str(worker.pid) for worker in workers)
                for tick in range(0, duration, 10):
                    await asyncio.sleep(max(0, start + tick - monotonic()))
                    sample = await asyncio.create_subprocess_exec(
                        "ps", "-o", "rss=", "-p", pids, stdout=asyncio.subprocess.PIPE
                    )
                    output, _ = await sample.communicate()
                    memory = [int(value) for value in output.split()]
                    assert len(memory) == replicas
                    rss.append(sum(memory) / 1024)
                    print(f"elapsed={tick} rss_mib={rss[-1]:.1f}", flush=True)

                await asyncio.sleep(max(0, end - monotonic()))

            for index in range(size):
                await asyncio.sleep(max(0, start + index / rate - monotonic()))
                item = replace(
                    member_update(heads[0]),
                    guild_id=str(90000 + index % 8),
                    joined_at=heads[0].joined_at,
                )

                before = monotonic()

                async with session.begin():
                    await inbox.add(item, subscription=InboxSubscription.COMMAND)

                sent = monotonic()
                submitted[str(item.event_id)] = sent
                writes.append(sent - before)
                assert all(worker.returncode is None for worker in workers)

            completed = (
                select(func.count())
                .select_from(row)
                .where(row.status == MessageStatus.PROCESSED)
            )

            while True:
                async with session.begin():
                    count = await session.scalar(completed)

                if count == 2 * (size + len(blocked)):
                    break

                assert all(worker.returncode is None for worker in workers)
                await asyncio.sleep(0.1)
    finally:
        for worker in workers:
            if worker.returncode is None:
                worker.terminate()

        try:
            async with asyncio.timeout(20):
                logs = await asyncio.gather(
                    *(worker.communicate() for worker in workers)
                )
        finally:
            for worker in workers:
                if worker.returncode is None:
                    worker.kill()
                    await worker.wait()

    assert all(worker.returncode == 0 for worker in workers)
    records = sorted(
        (float(at), sub, outcome, identity, replica)
        for replica, (log, _) in enumerate(logs)
        for line in log.decode().splitlines()
        for sub, outcome, identity, at in [line.split()]
    )
    completed_at: dict[tuple[str, str], float] = {}
    subscriptions = ("command", "evidence")
    timeout_count = stale = overlaps = errors = saved = skipped = cleared = 0

    remaining: list[float] = []
    durations: list[float] = []

    longest = 0
    intervals: list[float] = []

    for name in subscriptions:
        streak = [0] * replicas
        last: dict[str, float] = {}
        trace: list[tuple[float, str, int, int]] = []
        active: set[tuple[str, int]] = set()
        saving: dict[tuple[str, int], float] = {}
        attempted: set[str] = set()

        for at, sub, outcome, identity, replica in records:
            if sub != name:
                continue

            if outcome == "cleared":
                cleared += 1
                continue

            if outcome == "remaining":
                remaining.append(at)
                continue

            if outcome == "saving":
                saving[identity, replica] = at
                continue

            if outcome in {"skipped", "stale"}:
                streak[replica] += 1
                longest = max(longest, streak[replica])
            elif outcome != "attempt":
                streak[replica] = 0

            if outcome == "idle":
                continue

            if outcome == "done":
                assert (name, identity) not in completed_at
                completed_at[name, identity] = at
                continue

            assert identity in blocked[:groups]
            trace.append(
                (round(at - start, 3), outcome, blocked.index(identity), replica)
            )

            if outcome == "attempt":
                if identity in last:
                    intervals.append(at - last[identity])

                last[identity] = at
                overlaps += int(any(key == identity for key, _ in active))
                assert all(worker != replica for _, worker in active)
                active.add((identity, replica))
                attempted.add(identity)
                timeout_count += 1
            else:
                assert outcome in {"saved", "stale", "skipped"} or outcome.startswith(
                    "error_"
                )
                durations.append(at - saving.pop((identity, replica)))
                active.remove((identity, replica))
                skipped += int(outcome == "skipped")
                stale += int(outcome == "stale")
                saved += int(outcome == "saved")
                errors += int(outcome.startswith("error_"))

        if not FAST:
            print(name, trace, flush=True)
        assert not active
        assert not saving
        assert attempted == (set(blocked[:groups]) if delay else set())

    assert timeout_count == saved + stale + errors + skipped
    assert mode not in {"bounded", "baseline"} or skipped == 0

    if mode != "standard":
        assert len(remaining) + cleared == saved

    blocked_times = [
        completed_at[name, key] for name in subscriptions for key in blocked
    ]
    assert min(blocked_times) >= end
    assert len(completed_at) == 2 * (size + len(blocked))
    samples = [
        max(completed_at[name, key] for name in subscriptions) - sent
        for key, sent in submitted.items()
    ]
    if REPEATED:
        totals = [
            (int(key), int(at)) for at, sub, _, key, _ in records if sub == "stats"
        ]
        assert len(totals) == replicas
        if FAST:
            assert errors == 0
            print(
                f"fast mode={mode} longest={longest} min_interval_ms={min(intervals, default=0) * 1000:.1f}",
                flush=True,
            )

        for name in subscriptions:
            if mode.startswith("instant-"):
                continue

            assert (
                sum(
                    sub == name and outcome == "skipped"
                    for _, sub, outcome, _, _ in records
                )
                >= 2
            )

        if FAILURES:
            cpu = [at for at, sub, _, _, _ in records if sub == "cpu"]
            assert len(cpu) == replicas
            assert saved > 0
            elapsed = monotonic() - start
            print(
                f"failures={timeout_count} skipped={skipped} stale={stale} saved={saved} "
                f"empty={sum(n for n, _ in totals)} sql={sum(n for _, n in totals)} "
                f"rss_peak_mib={max(rss):.1f} cpu_seconds={sum(cpu):.2f} "
                f"cpu_cores={sum(cpu) / elapsed:.3f} elapsed={elapsed:.2f} "
                f"recovery_s={max(blocked_times) - end:.2f}",
                flush=True,
            )
            return

        healthy = list(submitted)
        by_group = [samples[index::8] for index in range(8)]
        progress = [
            sum(
                max(completed_at[name, key] for name in subscriptions) <= end
                for key in healthy[index::8]
            )
            for index in range(8)
        ]
        if mode != "handoff-pause":
            assert all(progress)

        print(f"starved_groups={progress.count(0)}", flush=True)
        print(
            f"activity groups={groups} mode={mode} empty={sum(n for n, _ in totals)} "
            f"sql={sum(n for _, n in totals)} healthy_at_end={sum(progress)} "
            f"slowest_count={min(progress)} worst_p95_ms={max(map(p95_ms, by_group)):.1f}",
            flush=True,
        )

    print(
        f"groups={groups} replicas={replicas} mode={mode} delay={delay} events={size} {'failures' if FAST else 'timeouts'}={timeout_count} "
        f"skipped={skipped} cleared={cleared} saved={saved} errors={errors} stale={stale} overlaps={overlaps} write_p95_ms={p95_ms(writes):.1f} "
        f"write_max_ms={max(writes) * 1000:.1f} send_s={max(submitted.values()) - start:.2f} "
        f"p95_ms={p95_ms(samples):.1f} max_ms={max(samples) * 1000:.1f} "
        f"save_max_ms={max(durations, default=0) * 1000:.1f} "
        f"save_busy_s={sum(durations):.2f} remaining_min_s={min(remaining, default=float('nan')):.3f} "
        f"recovery_s={max(blocked_times) - end:.2f}",
        flush=True,
    )


@pytest.mark.skipif(
    not CLUSTER or COMPARISON != "skip", reason="Run with just load-skip-locked"
)
async def test_deferral_under_held_lock(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    assert isinstance(inbox, SQLAlchemyInboxAdapter)
    subscription = InboxSubscription.COMMAND
    row = InboxDeliveryModel

    async with session.begin():
        await inbox.add(member_observed, subscription=subscription)

    async with session.begin() as attempt:
        assert (
            await inbox.get_next_pending(subscription=subscription) == member_observed
        )
        await attempt.rollback()

    async with migration_engine.connect() as other:

        async def hold(ready: asyncio.Event) -> None:
            async with other.begin() as owner:
                await other.execute(
                    update(row)
                    .where(
                        row.event_id == member_observed.event_id,
                        row.subscription == subscription,
                    )
                    .values(status=MessageStatus.PROCESSING)
                )
                ready.set()
                await asyncio.sleep(2)
                await owner.rollback()

        for mode in ("baseline", "skip", "skip", "baseline"):
            ready = asyncio.Event()
            lock = (
                patch.object(inbox, "_lock_delivery", return_value=True)
                if mode == "baseline"
                else nullcontext()
            )

            async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
                holder = tasks.create_task(hold(ready))
                await ready.wait()
                start = monotonic()

                with lock:
                    async with session.begin() as writer:
                        saved = await inbox.defer_selected(
                            delay_ms=10000,
                            error_code="query_timeout",
                            count_failure=False,
                        )
                        elapsed = monotonic() - start

                        if mode == "skip":
                            assert saved is DeferralOutcome.SKIPPED
                            assert not holder.done()
                        else:
                            assert saved is DeferralOutcome.SAVED

                        await writer.rollback()

            print(f"held_lock mode={mode} update_ms={elapsed * 1000:.1f}", flush=True)

    async with session.begin():
        assert await session.scalar(select(row.next_attempt_at)) is None
        assert (
            await inbox.get_next_pending(subscription=subscription) == member_observed
        )
