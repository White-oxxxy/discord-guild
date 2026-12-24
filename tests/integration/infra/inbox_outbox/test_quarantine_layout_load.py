import os
from collections import defaultdict
from statistics import median, quantiles
from time import perf_counter_ns
from uuid import UUID, uuid4

import pytest
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from src.infra.adapters.inbox_outbox.message import InboxSubscription
from tests.factories.quarantine import LAYOUTS, QuarantineLayout, prepare_quarantine

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_QUARANTINE_TIMINGS") != "1",
    reason="Run quarantine timings separately",
)


async def assert_heads(
    conn: AsyncConnection,
    layout: QuarantineLayout,
    expected: int | None,
) -> None:
    statement = text(layout.head())
    for sub in ("command", "evidence"):
        for guild, position in (("1", expected), ("2", 101)):
            params = {"subscription": sub, "guild": guild}
            assert await conn.scalar(statement, params) == position


async def check_limits(conn: AsyncConnection) -> None:
    for layout in LAYOUTS:
        first, second = uuid4(), uuid4()
        insert = text(layout.change(resolve=False))
        resolve = text(layout.change(resolve=True))

        async with conn.begin() as transaction:
            for identity, position in ((first, 101), (second, 103)):
                params = {
                    "id": identity,
                    "guild": "1",
                    "position": position,
                    "payload": b"record",
                }
                assert await conn.scalar(insert, params) == identity
                assert await conn.scalar(insert, params) is None

            await assert_heads(conn, layout, None)
            assert await conn.scalar(resolve, {"id": first}) == first
            assert await conn.scalar(resolve, {"id": first}) is None
            await assert_heads(conn, layout, 101)

            await conn.exec_driver_sql(
                "UPDATE inbox_deliveries SET status='PROCESSED' WHERE queue_key='1' AND stream_position < 103"
            )
            await assert_heads(conn, layout, None)

            assert await conn.scalar(resolve, {"id": second}) == second
            await assert_heads(conn, layout, 103)
            await transaction.rollback()

        async with conn.begin():
            query = text(f"SELECT count(*) FROM quarantine_{layout.name}")
            assert await conn.scalar(query) == 2048
            assert await conn.scalar(text("SELECT count(*) FROM barriers")) == 0


async def populate(conn: AsyncConnection, previous: int, blocked: int) -> None:
    async with conn.begin():
        if blocked:
            for layout in LAYOUTS:
                await conn.exec_driver_sql(
                    f"INSERT INTO quarantine_{layout.name} "
                    "SELECT gen_random_uuid(), i::STRING, 101, repeat('x',4096)::BYTES, NULL "
                    f"FROM generate_series({previous + 1},{blocked}) AS t(i)"
                )
            await conn.exec_driver_sql(
                "INSERT INTO barriers SELECT guild_id, position, id FROM quarantine_split "
                f"WHERE resolved_at IS NULL AND guild_id::INT > {previous}"
            )

    for table in ("quarantine_single", "barriers", "inbox_deliveries"):
        async with conn.begin():
            await conn.exec_driver_sql(f"ANALYZE {table}")


def summarize(name: str, samples: dict[str, list[float]]) -> None:
    for mode, times in samples.items():
        p95 = quantiles(times, n=100, method="inclusive")[94]
        print(name, mode, len(times), round(median(times), 3), round(p95, 3))


async def read_timings(conn: AsyncConnection, blocked: int) -> None:
    for operation in ("batch", "head"):
        samples: dict[str, list[float]] = defaultdict(list)
        statements: dict[str, str] = {}

        for layout in LAYOUTS:
            if operation == "batch":
                statements[layout.name] = layout.batch(conn, InboxSubscription.COMMAND)
            else:
                statements[layout.name] = layout.head()

        if not blocked:
            statements["baseline"] = (
                LAYOUTS[0].batch(conn, InboxSubscription.COMMAND, baseline=True)
                if operation == "batch"
                else LAYOUTS[0].head(baseline=True)
            )

        params = {"guild": "1", "subscription": "command"}
        for name, query in statements.items():
            async with conn.begin():
                plan = await conn.execute(text("EXPLAIN " + query), params)
                tables = [r[0].strip() for r in plan if "table:" in r[0]]
                print("PLAN", blocked, operation, name, *tables)

        names = list(statements)
        for block in range(6):
            offset = block % len(names)
            order = names[offset:] + names[:offset]
            if block >= 3 and len(names) == 3:
                order.reverse()

            for name in order:
                statement = text(statements[name])
                for index in range(23):
                    start = perf_counter_ns()
                    async with conn.begin():
                        rows = (await conn.execute(statement, params)).all()
                    duration = (perf_counter_ns() - start) / 1_000_000

                    if operation == "batch":
                        assert [int(r[2]) for r in rows] == list(
                            range(blocked + 1, min(blocked + 17, 513))
                        )
                    else:
                        assert [int(r[0]) for r in rows] == ([] if blocked else [101])

                    if index >= 3:
                        samples[name].append(duration)

        summarize(f"{operation}-{blocked}", samples)


async def measure_change(
    conn: AsyncConnection,
    layout: QuarantineLayout,
    identity: UUID,
    *,
    resolve: bool,
) -> float:
    statement = text(layout.change(resolve=resolve))
    params = {
        "id": identity,
        "guild": "900",
        "position": 101,
        "payload": os.urandom(4096),
    }

    start = perf_counter_ns()
    async with conn.begin():
        result = await conn.scalar(statement, params)
    elapsed = (perf_counter_ns() - start) / 1_000_000

    assert result == identity
    return elapsed


async def write_timings(conn: AsyncConnection, *, immediate: bool) -> None:
    samples: dict[str, list[float]] = defaultdict(list)
    for block in range(6):
        for layout in LAYOUTS if block % 2 == 0 else reversed(LAYOUTS):
            identities = [uuid4() for _ in range(23)]
            groups = (
                [[identity] for identity in identities] if immediate else [identities]
            )

            for group in groups:
                for resolve in (False, True):
                    action = "resolve" if resolve else "insert"
                    for identity in group:
                        duration = await measure_change(
                            conn, layout, identity, resolve=resolve
                        )

                        if identity not in identities[:3]:
                            samples[f"{layout.name}-{action}"].append(duration)

    summarize("immediate" if immediate else "delayed", samples)


async def test_quarantine_layouts(migration_engine: AsyncEngine) -> None:
    await prepare_quarantine(migration_engine)
    async with migration_engine.connect() as conn:
        await check_limits(conn)
        calls = 0

        def count_calls(*args: object) -> None:
            nonlocal calls
            calls += 1

        event.listen(conn.sync_connection, "before_cursor_execute", count_calls)
        previous = 0
        for blocked in (0, 64, 512):
            await populate(conn, previous, blocked)
            before = calls
            await read_timings(conn, blocked)
            layouts = 2 if blocked else 3
            assert calls - before == 2 * layouts * (1 + 6 * 23)
            previous = blocked

        for immediate in (True, False):
            before = calls
            await write_timings(conn, immediate=immediate)
            assert calls - before == 2 * 2 * 6 * 23


async def test_quarantine_precheck(migration_engine: AsyncEngine) -> None:
    await prepare_quarantine(migration_engine)

    async with migration_engine.connect() as conn:
        subscription = InboxSubscription.COMMAND
        baseline = text(LAYOUTS[0].batch(conn, subscription, baseline=True))
        checks = {
            "single": text(
                "SELECT EXISTS(SELECT 1 FROM quarantine_single WHERE resolved_at IS NULL)"
            ),
            "split": text("SELECT EXISTS(SELECT 1 FROM barriers)"),
        }

        for blocked in (0, 64):
            await populate(conn, 0, blocked)
            samples: dict[str, list[float]] = defaultdict(list)

            for layout in LAYOUTS:
                guarded = text(layout.batch(conn, subscription))
                for block in range(6):
                    for check in (False, True) if block % 2 == 0 else (True, False):
                        for index in range(23):
                            start = perf_counter_ns()
                            async with conn.begin():
                                query = guarded
                                if check:
                                    active = await conn.scalar(checks[layout.name])
                                    query = guarded if active else baseline

                                rows = (await conn.execute(query)).all()
                            elapsed = (perf_counter_ns() - start) / 1_000_000

                            assert [int(r[2]) for r in rows] == list(
                                range(blocked + 1, blocked + 17)
                            )
                            if index >= 3:
                                mode = "precheck" if check else "direct"
                                samples[f"{layout.name}-{mode}"].append(elapsed)

            summarize(f"batch-{blocked}", samples)
