import asyncio
import json
import os
import signal
import sys
from collections import Counter
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from time import monotonic
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxBatchIntegrityException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.convertors.outbox import OutboxMessageModelConvertor
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.event_store import (
    AggregateStreamModel,
    DomainEventModel,
    EventSequenceEntryModel,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.command_rates import report_rates
from tests.factories.command_sql import report_sql
from tests.factories.search_latency import report_latency
from tests.fixtures.commands_connection import configure_commands
from tests.fixtures.node_memory import node_pids, process_group
from tests.fixtures.sql_cluster import SqlCluster

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_COMMANDS_REPLICAS") != "1",
        reason="Run with just load-commands-replicas",
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


def memory(workers: list[asyncio.subprocess.Process]) -> list[float]:
    totals = Counter()
    for worker in workers:
        assert worker.returncode is None
        for line in Path(f"/proc/{worker.pid}/status").read_text().splitlines():
            if line.startswith(("VmRSS:", "RssAnon:")):
                key, value, _ = line.split()
                totals[key] += int(value)
    return [round(totals[k] / 1024, 2) for k in ("VmRSS:", "RssAnon:")]


async def drained(
    engine: AsyncEngine,
    workers: list[asyncio.subprocess.Process],
    *,
    commands_only: bool = False,
) -> None:
    pending = (
        select(InboxDeliveryModel.id)
        .where(InboxDeliveryModel.status != MessageStatus.PROCESSED)
        .limit(1)
    )
    if commands_only:
        pending = pending.where(
            InboxDeliveryModel.subscription == InboxSubscription.COMMAND
        )
    async with asyncio.timeout(150):
        while True:
            assert all(worker.returncode is None for worker in workers)
            async with engine.connect() as conn:
                active = await conn.scalar(pending)
            if active is None:
                return
            await asyncio.sleep(0.25)


def report_paced(
    series: int,
    sub: str,
    origin: float,
    commits: dict[UUID, float],
    released: dict[UUID, float],
    probes: dict[tuple[str, UUID], list[float]],
    skipped: set[tuple[str, UUID]],
    records: dict[tuple[str, UUID], tuple[float, float]],
    published: dict[UUID, tuple[str, int, int]],
) -> None:
    def ms(delta: float) -> float:
        return round(delta * 1000, 2)

    data: dict[str, list[float]] = {
        "lag": [],
        "first": [],
        "retry": [],
        "late": [],
        "depth": [],
        "age": [],
    }
    assert len(commits) == 480
    for index, (identity, commit) in enumerate(commits.items()):
        data["lag"].append(ms(commit - origin - index / 10))
        if published[identity][0] != "loaded":
            continue

        key = sub, identity
        starts = sorted(probes[key])
        unlock = released[identity]
        data["first"].append(ms(starts[0] - commit))
        if starts[0] >= unlock:
            data["late"].append(ms(starts[0] - unlock))
        elif key in skipped:
            after = [start for start in starts if start >= unlock]
            if after:
                data["retry"].append(ms(after[0] - unlock))

    assert len(data["first"]) == 24
    for second in range(1, 49):
        now = origin + second
        pending = [
            commit
            for identity, commit in commits.items()
            if commit <= now < records[sub, identity][1]
        ]
        data["depth"].append(len(pending))
        data["age"].append(ms(now - min(pending, default=now)))

    print(f"phase=paced series={series} sub={sub} ms={json.dumps(data)}", flush=True)


@pytest.mark.skipif(
    os.getenv("GUILD_COMPARE_OUTBOX") != "1",
    reason="Run with just load-commands-outbox",
)
async def test_member_outbox_batch(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    directory = await queue_request.get(DirectoryObservationHandler)
    outbox = await queue_request.get(Outbox)
    add_many = outbox.add_many
    observation = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )

    async def duplicate(events: tuple[BaseIntegrationEvent, ...]) -> None:
        assert len(events) == 5
        await add_many((*events, events[0]))

    with (
        patch.object(outbox, "add_many", side_effect=duplicate),
        pytest.raises(OutboxBatchIntegrityException),
    ):
        async with session.begin():
            await directory.handle(observation)

    async with session.begin():
        for table in (
            AggregateStreamModel,
            DomainEventModel,
            EventSequenceEntryModel,
            DirectoryObservationModel,
            OutboxMessageModel,
        ):
            assert await session.scalar(select(func.count()).select_from(table)) == 0

    with patch.object(outbox, "add_many", wraps=add_many) as batch:
        async with session.begin():
            await directory.handle(observation)
        async with session.begin():
            await directory.handle(observation)

        batch.assert_awaited_once()
        assert batch.await_args is not None
        events: tuple[BaseIntegrationEvent, ...] = batch.await_args.args[0]

    assert [event.event_type for event in events] == [
        "discord.profile.snapshot",
        "guild.member.snapshot",
        "guild.membership.recorded",
        "guild.member_role.recorded",
        "guild.member_role.recorded",
    ]
    row = OutboxMessageModel
    ordered = select(row).order_by(row.event_created_at, row.id)
    async with session.begin():
        stored = [
            OutboxMessageModelConvertor.from_orm(item)
            for item in await session.scalars(ordered)
        ]
        assert len(stored) == 5
        assert {item.event_id for item in stored} == {
            event.event_id for event in events
        }
        assert all(item.status == MessageStatus.PENDING for item in stored)

    async with session.begin():
        await session.execute(delete(row))
        for event in events:
            await outbox.add(event)
        single = [
            OutboxMessageModelConvertor.from_orm(item)
            for item in await session.scalars(ordered)
        ]
        assert len(single) == len(stored)
        for actual, expected in zip(stored, single, strict=True):
            assert actual == replace(expected, id=actual.id)


def database_usage(groups: list[Path]) -> list[float]:
    cpu = memory_bytes = 0

    for group in groups:
        counters = dict(
            line.split() for line in (group / "cpu.stat").read_text().splitlines()
        )
        cpu += int(counters["usage_usec"])
        memory_bytes += int((group / "memory.current").read_text())

    return [monotonic(), cpu / 1_000_000, memory_bytes / 2**20]


async def test_replicas(
    sql_cluster: SqlCluster,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
) -> None:
    configure_commands(config_path, pool_size=4, max_overflow=0)
    config = config_path.read_text()
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    observations = set()
    paced = os.getenv("GUILD_PACED") == "1"
    order = [(1, 1), (3, 2), (1, 2), (3, 1)]

    rates = paced and os.getenv("GUILD_RATES") == "1"
    matrix = [
        (5, False),
        (5, True),
        (15, True),
        (15, False),
        (20, False),
        (20, True),
        (10, True),
        (10, False),
    ]
    sql = rates and os.getenv("GUILD_SQL_PHASES") == "1"
    compare = sql and os.getenv("GUILD_COMPARE_OUTBOX") == "1"
    compare_open = sql and os.getenv("GUILD_COMPARE_OPEN") == "1"
    concurrent = rates and os.getenv("GUILD_CONCURRENT_SAVE") == "1"
    diagnose = concurrent and os.getenv("GUILD_TRACE_CONFLICTS") == "1"
    compare_save = concurrent or (sql and os.getenv("GUILD_COMPARE_SAVE") == "1")
    comparison = [(10, False), (10, True), (15, True), (15, False)]
    comparison += comparison[::-1]
    profiles = [(1, 2)] * len(matrix) if rates else order + order[::-1]

    if concurrent:
        profiles = [(3, 2)] * len(comparison)

    compare_search = diagnose and os.getenv("GUILD_COMPARE_SEARCH") == "1"
    profile_handler = compare_search and os.getenv("GUILD_HANDLER_PROFILE") == "1"
    if profile_handler:
        assert sql and os.getenv("GUILD_STORE_SQL") == "1"
        comparison = [(rate, True) for rate in (6, 10, 15, 20, 20, 15, 10, 6)]

    compare_progress = profile_handler and os.getenv("GUILD_COMPARE_PROGRESS") == "1"
    if compare_progress:
        comparison = [(10, False), (10, True), (15, True), (15, False)]
        comparison += comparison[::-1]

    latency = compare_search and os.getenv("GUILD_SEARCH_LATENCY") == "1"
    if latency:
        comparison = [(10, split) for _, split in comparison]
    scaling = diagnose and os.getenv("GUILD_EVIDENCE_SCALING") == "1"
    nodes: list[Path] = []
    schedule = [(1, False), (1, True), (2, True), (2, False), (3, False), (3, True)]
    schedule += schedule[::-1]

    if scaling:
        profiles = [(count, 2) for count, _ in schedule]
    if compare_search:
        profiles = [(2, 2)] * len(comparison)

    if scaling or compare_search:
        nodes = [
            process_group(pid, Path("/proc"), Path("/sys/fs/cgroup"))
            for pid in node_pids(sql_cluster.project).values()
        ]

    unexpected: list[str] = []
    for series, (replicas, rounds) in enumerate(profiles):
        rate, locked = matrix[series] if rates and not scaling else (10, True)
        deferred = False
        if (sql or concurrent) and not scaling:
            rate, deferred = comparison[series]
            locked = False
        read_first = compare_progress and deferred
        split = compare_search and (compare_progress or deferred)
        batch = compare and deferred
        fast_open = compare_open and deferred
        shared_profiles = concurrent and (compare_search or not diagnose or deferred)
        save_batch = compare_save and deferred and not diagnose
        if compare or compare_open or compare_save:
            deferred = False

        if scaling:
            rate, locked = 15, False
            shared_profiles = True
            deferred = schedule[series][1]

        idle = 100 if latency and series in (2, 3, 4, 5) else 500
        config_path.write_text(
            config.replace(
                "idle_interval_ms = 500", f"idle_interval_ms = {idle}"
            ).replace("max_candidate_rounds = 2", f"max_candidate_rounds = {rounds}")
        )
        workers: list[asyncio.subprocess.Process] = []
        paths = []
        groups: Counter[int] = Counter()
        targets: dict[UUID, tuple[UUID, float]] = {}
        published: dict[UUID, tuple[str, int, int]] = {}
        released: dict[UUID, float] = {}
        points: list[list[float]] = []
        commits: dict[UUID, float] = {}
        probes: dict[tuple[str, UUID], list[float]] = {}
        base = 10000 + series * 1000

        async def send(group: int, kind: str, *, shared: bool = False) -> UUID:
            number = len(observations) + 1
            identity = uuid4()
            observations.add(identity)
            groups[group] += 1
            when = member_observed.observed_at + timedelta(seconds=number)
            item = replace(
                member_observed,
                event_id=uuid4(),
                aggregate_id=str(identity),
                observation_id=identity,
                guild_id=str(base + group),
                user_id=str(100000 + number - int(shared)),
                source_key=f"session-1:{number}",
                stream_position=groups[group],
                accurate_at=when,
                observed_at=when,
                joined_at=when,
            )
            await inbox.add(item, subscription=InboxSubscription.COMMAND)
            published[item.event_id] = (kind, group, groups[group])
            return item.event_id

        load_start = 0.0
        try:
            print(
                f"phase=start series={series} replicas={replicas} rounds={rounds}",
                flush=True,
            )
            for index in range(replicas):
                path = config_path.parent / f"worker-{series}-{index}.log"
                paths.append(path)
                with path.open("w") as log:
                    workers.append(
                        await asyncio.create_subprocess_exec(
                            sys.executable,
                            "-m",
                            "tests.factories.round_worker",
                            str(rounds),
                            "separate" if compare and not batch else "batch",
                            "read-always"
                            if compare_open and not fast_open
                            else "normal",
                            "separate-saves"
                            if compare_save and not save_batch
                            else "save-batch",
                            "combined-search"
                            if compare_search and not split
                            else "split-search",
                            "short-idle" if idle == 100 else "normal-idle",
                            "insert-first"
                            if compare_progress and not read_first
                            else "read-first",
                            stdout=log,
                        )
                    )

            async with asyncio.timeout(45):
                while not all("ready" in path.read_text() for path in paths):
                    assert all(w.returncode is None for w in workers)
                    await asyncio.sleep(0.1)

            async with session.begin():
                for index in range(24):
                    await send(300 + index, "warm")
            await drained(migration_engine, workers)
            await asyncio.sleep(1)
            points.append(memory(workers))

            if deferred:
                for worker in workers:
                    worker.send_signal(signal.SIGUSR1)
                async with asyncio.timeout(10):
                    while not all(
                        "paused" in path.read_text().splitlines() for path in paths
                    ):
                        assert all(worker.returncode is None for worker in workers)
                        await asyncio.sleep(0.05)

            initial = database_usage(nodes)
            origin = monotonic()
            cycles = 12 if rates else 24 if paced else 16
            for cycle in range(cycles):
                loaded = paced or cycle >= 4
                deadline = origin + cycle * 2
                if paced:
                    await asyncio.sleep(max(0, deadline - monotonic()))
                if cycle == 4:
                    load_start = monotonic()
                row = InboxDeliveryModel
                async with session.begin():
                    head = await send(100 + cycle, "loaded" if loaded else "idle")
                    if not paced:
                        await send(100 + cycle, "follower")
                    ids = (
                        await session.scalars(
                            select(row.id).where(row.event_id == head)
                        )
                    ).all()
                    assert len(ids) == 2
                    await session.execute(
                        update(row)
                        .where(row.id.in_(ids))
                        .values(
                            next_attempt_at=func.now()
                            + text("INTERVAL '500 milliseconds'")
                        )
                    )

                if paced:
                    commits[head] = monotonic()

                async with migration_engine.connect() as blocker:
                    if not locked:
                        start = commits[head]
                        released[head] = start
                    else:
                        held = await blocker.scalars(
                            select(row.id)
                            .where(row.id.in_(ids), row.status == MessageStatus.PENDING)
                            .with_for_update()
                        )
                        assert set(held) == set(ids)
                        start = monotonic()
                        for target in ids:
                            targets[target] = head, start + 0.5
                    if paced:
                        for tick in range(1, 2 * rate):
                            if locked and tick == (13 * rate + 9) // 10:
                                await asyncio.sleep(
                                    max(0, deadline + 1.3 - monotonic())
                                )
                                released[head] = monotonic()
                                await blocker.rollback()

                            await asyncio.sleep(
                                max(0, deadline + tick / rate - monotonic())
                            )
                            async with session.begin():
                                if tick == 1:
                                    identity = await send(100 + cycle, "follower")
                                elif tick == 7:
                                    identity = await send(200 + cycle, "rare")
                                else:
                                    identity = await send(
                                        tick % 12 if sql or concurrent else tick,
                                        "hot",
                                        shared=shared_profiles and tick % 2 == 1,
                                    )

                            commits[identity] = monotonic()
                            if tick == 7:
                                released[identity] = commits[identity]

                        points.append(memory(workers))
                        continue

                    if loaded:
                        async with session.begin():
                            for group in range(12):
                                await send(group, "hot")

                        for tick in range(1, 5):
                            await asyncio.sleep(
                                max(0, start + tick * 0.24 - monotonic())
                            )
                            async with session.begin():
                                identity = (
                                    await send(200 + cycle, "rare")
                                    if tick == 3
                                    else await send(12 + tick, "hot")
                                )
                            if tick == 3:
                                released[identity] = monotonic()

                    await asyncio.sleep(
                        max(0, start + 1.12 + (cycle % 4) * 0.1 - monotonic())
                    )
                    released[head] = monotonic()
                    await blocker.rollback()

                if loaded:
                    for tick in range(3):
                        await asyncio.sleep(0.22)
                        async with session.begin():
                            await send(17 + tick, "hot")
                else:
                    await drained(migration_engine, workers)
                    await asyncio.sleep(0.6)
                points.append(memory(workers))

            load_end = monotonic()
            if deferred or scaling or compare_search:
                await drained(migration_engine, workers, commands_only=True)
            commands_done = database_usage(nodes)
            if deferred:
                for worker in workers:
                    worker.send_signal(signal.SIGUSR2)
            await drained(migration_engine, workers)
            if scaling or compare_search:
                usage = [initial, commands_done, database_usage(nodes)]
                print(
                    f"phase=scale series={series} replicas={replicas} deferred={int(deferred)} usage={json.dumps(usage)}",
                    flush=True,
                )
            await asyncio.sleep(3)
            points.append(memory(workers))

        finally:
            for worker in workers:
                if worker.returncode is None:
                    worker.terminate()
            try:
                async with asyncio.timeout(40):
                    await asyncio.gather(*(w.wait() for w in workers))
            finally:
                for worker in workers:
                    if worker.returncode is None:
                        worker.kill()
                        await worker.wait()

        assert all(w.returncode == 0 for w in workers)
        skipped = set()
        records = {}
        retries = errors = other = 0
        peaks = []
        empty = []
        for path in paths:
            for line in path.read_text().splitlines():
                parts = line.split()
                if concurrent and parts[0] in ("other", "error"):
                    print(f"phase=poll series={series} {line}", flush=True)
                    if parts[0] != "error" or parts[4] != "serialization_conflict":
                        unexpected.append(line)

                if parts[0] == "done":
                    _, sub, key, enter, done, attempts = parts
                    identity = UUID(key)
                    assert (sub, identity) not in records
                    records[sub, identity] = (float(enter), float(done))
                    retries += int(attempts) - 1
                elif parts[0] == "probe" and UUID(parts[2]) in targets:
                    head, _ = targets[UUID(parts[2])]
                    probes.setdefault((parts[1], head), []).append(float(parts[3]))
                elif parts[0] == "miss" and UUID(parts[2]) in targets:
                    head, due = targets[UUID(parts[2])]
                    if due <= float(parts[3]) and float(parts[4]) <= released[head]:
                        skipped.add((parts[1], head))
                elif parts[0] == "error":
                    errors += 1
                elif parts[0] == "other":
                    other += 1
                elif parts[0] == "empty":
                    empty.append(round(1000 * (float(parts[3]) - float(parts[2])), 2))
                    retries += int(parts[4]) - 1
                elif parts[0] == "peak":
                    peaks.append(int(parts[1]))

        if sql:
            lines = [line for path in paths for line in path.read_text().splitlines()]
            report_sql(lines, series, rate, deferred, origin)
        if deferred:
            assert min(records["evidence", i][0] for i in commits) >= max(
                records["command", i][1] for i in commits
            )
        assert len(records) == len(published) * 2
        if compare_progress:
            async with session.begin():
                progress = DirectoryProgressModel
                expected = {str(base + key): value for key, value in groups.items()}
                actual = await session.execute(
                    select(progress.guild_id, progress.applied_position).where(
                        progress.guild_id.in_(list(expected))
                    )
                )
                assert dict(actual.all()) == expected

        if latency:
            report_latency(paths, series, split, idle, origin, commits, records)
        for sub in ("command", "evidence"):
            timings: dict[str, list[float]] = {"loaded": [], "idle": [], "rare": []}
            observed = []
            early = 0
            prior: dict[int, float] = {}
            for identity, (kind, group, position) in published.items():
                entered, done = records[sub, identity]
                assert entered >= prior.get(group, 0), (sub, group, position)
                prior[group] = entered
                if kind in timings:
                    assert done >= released[identity]
                    if kind == "rare" and done <= load_end:
                        early += 1
                    if kind == "loaded" and (sub, identity) in skipped:
                        observed.append(round(1000 * (done - released[identity]), 2))
                    if kind != "rare":
                        assert entered >= released[identity]
                    timings[kind].append(round(1000 * (done - released[identity]), 2))

            if compare or compare_open or compare_save:
                delivery_ms = [
                    round(1000 * (records[sub, i][1] - t), 3)
                    for i, t in commits.items()
                ]
                pending = sum(records[sub, i][1] > origin + 24 for i in commits)
                variant = f"outbox series={series} batch={int(batch)}"
                if compare_open:
                    variant = f"open series={series} fast={int(fast_open)}"
                elif compare_progress:
                    variant = (
                        f"progress_sql series={series} read_first={int(read_first)}"
                    )
                elif compare_search:
                    variant = f"search series={series} split={int(split)}"
                elif diagnose:
                    variant = f"conflicts series={series} shared={int(shared_profiles)}"
                elif compare_save:
                    variant = f"save series={series} batch={int(save_batch)}"

                print(
                    f"phase={variant} sub={sub} pending={pending} ms={json.dumps(delivery_ms)}",
                    flush=True,
                )

            if rates and sub == "command":
                report_rates(paths, series, rate, locked, origin, commits, records)
            elif paced and not rates:
                report_paced(
                    series,
                    sub,
                    origin,
                    commits,
                    released,
                    probes,
                    skipped,
                    records,
                    published,
                )

            timings["observed"] = observed
            print(
                f"phase=progress series={series} sub={sub} early={early} duration={load_end - load_start:.2f}",
                flush=True,
            )
            print(
                f"phase=release series={series} sub={sub} ms={json.dumps(timings)}",
                flush=True,
            )

        print(
            f"phase=memory series={series} replicas={replicas} rounds={rounds} retries={retries} errors={errors} other={other} max_buffer={max(peaks)} empty={len(empty)} points={json.dumps(points)}",
            flush=True,
        )

    async with session.begin():
        row = InboxDeliveryModel
        assert await session.scalar(select(func.count()).select_from(row)) == 2 * len(
            observations
        )
        assert await session.scalar(
            select(func.count())
            .select_from(row)
            .where(row.status == MessageStatus.PROCESSED, row.failure_count == 0)
        ) == 2 * len(observations)
        receipts = await session.scalars(
            select(DirectoryObservationModel.observation_id).where(
                DirectoryObservationModel.command_applied,
                DirectoryObservationModel.evidence_delivery_id.is_not(None),
            )
        )
        assert set(receipts) == observations
        assert await session.scalar(
            select(func.count()).select_from(OutboxMessageModel)
        ) == 5 * len(observations)

    assert not unexpected
