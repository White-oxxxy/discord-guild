import asyncio
import json
import os
import subprocess
from contextlib import AsyncExitStack
from pathlib import Path
from time import monotonic, sleep
from typing import Literal
from uuid import uuid4

import asyncpg
import pytest

from tests.fixtures.healthcheck import gateway_transitions, sample_healthcheck
from tests.fixtures.node_memory import node_pids, process_group
from tests.fixtures.probe_cost import measure_probe, select_probe
from tests.fixtures.sql_cluster import SqlCluster, _compose
from tests.fixtures.sql_outage import delayed_sql_responses, unavailable_sql_port

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_CRDB_HEALTHCHECK") != "1",
    reason="Run with just load-crdb-healthcheck",
)


def test_before_init() -> None:
    project = f"guild-test-{uuid4().hex}"

    try:
        _compose(project, "up", "-d", "crdb-1", "crdb-2", "crdb-3")
        sleep(5)
        for host in ("crdb-1", "crdb-2", "crdb-3"):
            with pytest.raises(subprocess.CalledProcessError) as error:
                _compose(
                    project,
                    "exec",
                    "-T",
                    host,
                    "curl",
                    "-fsS",
                    "--max-time",
                    "2",
                    "http://127.0.0.1:8080/health?ready=1",
                )
            assert error.value.returncode in (7, 22, 28)
    finally:
        _compose(project, "down", "--volumes")


async def _connect(cluster: SqlCluster) -> asyncpg.Connection:
    return await asyncpg.connect(
        host="127.0.0.1",
        port=cluster.port,
        user="root",
        database="defaultdb",
        ssl=False,
        timeout=5,
    )


async def _gateway(connection: asyncpg.Connection) -> str:
    return str(
        await connection.fetchval(
            "SELECT split_part(address, ':', 1) FROM crdb_internal.gossip_nodes "
            "WHERE node_id = crdb_internal.node_id()",
            timeout=5,
        )
    )


async def _check_sql(cluster: SqlCluster) -> str:
    connection = await _connect(cluster)
    try:
        assert await connection.fetchval("SELECT 1", timeout=10) == 1
        return await _gateway(connection)
    finally:
        await connection.close(timeout=5)


def _measure_memory(sql_cluster: SqlCluster) -> None:
    proc = Path("/proc")
    pids = node_pids(sql_cluster.project)
    groups = {
        host: process_group(pid, proc, Path("/sys/fs/cgroup"))
        for host, pid in pids.items()
    }
    observed = set()
    idle = set()
    start = monotonic()

    while monotonic() - start < 60:
        tick = monotonic()
        nodes = {}

        for host, pid in pids.items():
            sample = sample_healthcheck(pid, groups[host], proc)
            nodes[host] = sample

            if sample["stable"]:
                if sample["client"] is None:
                    idle.add(host)
                else:
                    observed.add(host)

        print(json.dumps({"phase": "healthcheck", "nodes": nodes}), flush=True)
        sleep(max(0, tick + 0.002 - monotonic()))

    assert observed == idle == pids.keys()


def _check_drain_and_recovery(sql_cluster: SqlCluster) -> None:
    project = sql_cluster.project
    gateway = ("exec", "-T", "crdb-3")
    query = (*gateway, "cockroach", "sql", "--insecure", "-e", "SELECT 1")
    _compose(project, *query)
    _compose(
        project,
        *gateway,
        "cockroach",
        "node",
        "drain",
        "--self",
        "--insecure",
        "--drain-wait=30s",
    )
    status = _compose(
        project,
        *gateway,
        "curl",
        "-sS",
        "--max-time",
        "2",
        "-o",
        "/dev/null",
        "-w",
        "%{http_code}",
        "http://127.0.0.1:8080/health?ready=1",
    )
    assert status == "503"

    with pytest.raises(subprocess.CalledProcessError):
        _compose(project, *query)

    for _ in range(30):
        if "Server cockroach/crdb-3 is DOWN" in _compose(
            project, "logs", "--no-color", "haproxy"
        ):
            break
        sleep(0.25)
    else:
        pytest.fail("HAProxy did not exclude the draining node")

    asyncio.run(_check_sql(sql_cluster))
    _compose(project, "restart", "--no-deps", "crdb-3", port=sql_cluster.port)
    _compose(
        project,
        "up",
        "-d",
        "--no-deps",
        "--wait",
        "--wait-timeout",
        "45",
        "crdb-3",
        port=sql_cluster.port,
    )
    _compose(project, *query)
    asyncio.run(_check_sql(sql_cluster))


def test_healthcheck_memory(sql_cluster: SqlCluster) -> None:
    asyncio.run(_check_sql(sql_cluster))
    _measure_memory(sql_cluster)
    _check_drain_and_recovery(sql_cluster)


async def _routes(cluster: SqlCluster) -> set[str]:
    return {await _check_sql(cluster) for _ in range(9)}


def _wait_for_routes(sql_cluster: SqlCluster) -> None:
    deadline = monotonic() + 30
    while asyncio.run(_routes(sql_cluster)) != {"crdb-1", "crdb-2", "crdb-3"}:
        assert monotonic() < deadline
        sleep(0.25)


def _wait_for_gateway(cluster: SqlCluster, state: str, previous: str) -> None:
    for _ in range(80):
        logs = _compose(cluster.project, "logs", "--no-color", "haproxy")
        if f"Server cockroach/crdb-3 is {state}" in logs[len(previous) :]:
            return
        sleep(0.25)

    pytest.fail(f"Gateway did not transition to {state}")


def test_sql_port_outage(sql_cluster: SqlCluster) -> None:
    _check_reset(sql_cluster)


def _check_reset(sql_cluster: SqlCluster) -> None:
    project = sql_cluster.project
    all_nodes = {"crdb-1", "crdb-2", "crdb-3"}
    assert asyncio.run(_routes(sql_cluster)) == all_nodes

    before = _compose(project, "logs", "--no-color", "haproxy")
    with unavailable_sql_port(sql_cluster):
        start = monotonic()
        _wait_for_gateway(sql_cluster, "DOWN", before)
        elapsed = monotonic() - start
        _compose(
            project,
            "exec",
            "-T",
            "haproxy",
            "wget",
            "-qO-",
            "-T",
            "2",
            "http://crdb-3:8080/health?ready=1",
        )
        assert asyncio.run(_routes(sql_cluster)) == {"crdb-1", "crdb-2"}
        during = _compose(project, "logs", "--no-color", "haproxy")

    start = monotonic()
    _wait_for_gateway(sql_cluster, "UP", during)
    recovery = monotonic() - start
    assert asyncio.run(_routes(sql_cluster)) == all_nodes
    print(
        f"phase=sql_outage down_seconds={elapsed:.3f} up_seconds={recovery:.3f}",
        flush=True,
    )


async def _probe(
    cluster: SqlCluster, connection: asyncpg.Connection | None = None
) -> tuple[str, float]:
    start = monotonic()
    try:
        if connection is None:
            result = await _check_sql(cluster)
        else:
            assert await connection.fetchval("SELECT 1", timeout=10) == 1
            result = "ok"
    except (TimeoutError, ConnectionError, asyncpg.PostgresConnectionError) as error:
        result = type(error).__name__

    return result, round(monotonic() - start, 3)


@pytest.mark.parametrize("mode", ["drop", "stall"])
async def test_silent_sql_outage(
    sql_cluster: SqlCluster, mode: Literal["drop", "stall"]
) -> None:
    await _check_silent_outage(sql_cluster, mode)


async def _check_silent_outage(
    sql_cluster: SqlCluster, mode: Literal["drop", "stall"]
) -> None:
    project = sql_cluster.project
    all_nodes = {"crdb-1", "crdb-2", "crdb-3"}
    sessions: dict[str, asyncpg.Connection] = {}
    connections: list[asyncpg.Connection] = []

    try:
        for _ in range(3):
            connection = await _connect(sql_cluster)
            connections.append(connection)
            sessions[await _gateway(connection)] = connection

        assert sessions.keys() == all_nodes
        before = _compose(project, "logs", "--no-color", "haproxy")

        with unavailable_sql_port(sql_cluster, mode=mode):
            start = monotonic()
            async with asyncio.TaskGroup() as tasks:
                existing = {
                    host: tasks.create_task(_probe(sql_cluster, conn))
                    for host, conn in sessions.items()
                }
                fresh = [tasks.create_task(_probe(sql_cluster)) for _ in range(9)]

                await asyncio.to_thread(_wait_for_gateway, sql_cluster, "DOWN", before)
                down = round(monotonic() - start, 3)

            old = {host: task.result() for host, task in existing.items()}
            new = [task.result() for task in fresh]
            print(f"phase=sql_{mode} existing={old} new={new}", flush=True)

            assert old["crdb-1"][0] == old["crdb-2"][0] == "ok"
            assert old["crdb-3"][0] != "ok"
            assert "crdb-3" not in {result for result, _ in new}
            assert {"crdb-1", "crdb-2"} <= {result for result, _ in new}
            _compose(
                project,
                "exec",
                "-T",
                "haproxy",
                "wget",
                "-qO-",
                "-T",
                "2",
                "http://crdb-3:8080/health?ready=1",
            )
            during = _compose(project, "logs", "--no-color", "haproxy")
            assert await _routes(sql_cluster) == {"crdb-1", "crdb-2"}

        start = monotonic()
        await asyncio.to_thread(_wait_for_gateway, sql_cluster, "UP", during)
        up = round(monotonic() - start, 3)
    finally:
        for conn in connections:
            conn.terminate()

    first = await _routes(sql_cluster)
    routes = first
    async with asyncio.timeout(30):
        while routes != all_nodes:
            await asyncio.sleep(0.25)
            routes = await _routes(sql_cluster)

    print(
        f"phase=sql_{mode} down_seconds={down} up_seconds={up} "
        f"first_routes={sorted(first)} restored_seconds={monotonic() - start:.3f}",
        flush=True,
    )


async def test_blocked_query(sql_cluster: SqlCluster) -> None:
    async with AsyncExitStack() as stack:
        sessions: dict[str, asyncpg.Connection] = {}
        for _ in range(3):
            connection = await _connect(sql_cluster)
            stack.push_async_callback(connection.close, timeout=5)
            sessions[await _gateway(connection)] = connection

        owner, observer, waiter = (sessions[f"crdb-{i}"] for i in range(1, 4))
        await owner.execute("CREATE TABLE probe_lock (id INT PRIMARY KEY)")
        await owner.execute("INSERT INTO probe_lock VALUES (1)")
        lock = "SELECT id FROM probe_lock WHERE id=1 FOR UPDATE"
        async with owner.transaction():
            assert await owner.fetchval(lock) == 1
            start = monotonic()
            waiting = asyncio.create_task(waiter.fetchval(lock, timeout=10))
            try:
                await asyncio.sleep(4)
                assert not waiting.done()
                assert await observer.fetchval(
                    "SELECT count(*) FROM crdb_internal.cluster_locks "
                    "WHERE table_name = 'probe_lock' AND NOT granted",
                    timeout=3,
                )
                assert await _routes(sql_cluster) == sessions.keys()
                with pytest.raises(TimeoutError):
                    await waiting
            finally:
                waiting.cancel()
                await asyncio.gather(waiting, return_exceptions=True)

        elapsed = monotonic() - start
        assert await waiter.fetchval(lock, timeout=5) == 1
        print(f"phase=sql_lock host=crdb-3 timeout_seconds={elapsed:.3f}", flush=True)


def test_probe_cost(sql_cluster: SqlCluster, tmp_path: Path) -> None:
    for mode in ("tcp", "builtin", "combined", "combined", "builtin", "tcp"):
        select_probe(sql_cluster, tmp_path, mode)
        assert asyncio.run(_routes(sql_cluster)) == {"crdb-1", "crdb-2", "crdb-3"}
        measure_probe(sql_cluster, mode)


@pytest.mark.skipif(
    os.getenv("GUILD_CRDB_INTERVALS") != "1",
    reason="Run with just load-crdb-intervals",
)
def test_probe_intervals(sql_cluster: SqlCluster, tmp_path: Path) -> None:
    for interval in (1, 2, 3, 5):
        select_probe(sql_cluster, tmp_path, "combined", interval=interval)
        _wait_for_routes(sql_cluster)

        measure_probe(sql_cluster, f"combined-{interval}s")

        for delay in (0, interval / 3, 2 * interval / 3):
            print(
                f"phase=sql_interval interval={interval} delay={delay:.3f}", flush=True
            )
            sleep(delay)
            _check_reset(sql_cluster)

            sleep(delay)
            asyncio.run(_check_silent_outage(sql_cluster, "drop"))

            sleep(delay)
            asyncio.run(_check_silent_outage(sql_cluster, "stall"))


async def _write_until(
    connection: asyncpg.Connection, key: int, deadline: float
) -> int:
    count = 0

    while monotonic() < deadline:
        value = await connection.fetchval(
            "UPDATE probe_writes SET n = n + 1 WHERE id = $1 RETURNING n",
            key,
            timeout=10,
        )
        count += 1
        assert value == count

    return count


async def _check_writes(cluster: SqlCluster, timeout: int) -> None:
    async with AsyncExitStack() as stack:
        connections = []
        hosts = set()
        for _ in range(12):
            connection = await _connect(cluster)
            stack.push_async_callback(connection.close, timeout=5)
            connections.append(connection)
            hosts.add(await _gateway(connection))

        assert hosts == {"crdb-1", "crdb-2", "crdb-3"}
        owner = connections[0]
        await owner.execute(
            "CREATE TABLE IF NOT EXISTS probe_writes (id INT PRIMARY KEY, n INT NOT NULL)"
        )
        await owner.execute(
            "UPSERT INTO probe_writes SELECT i, 0 FROM generate_series(1, 12) AS t(i)"
        )
        before = _compose(cluster.project, "logs", "--no-color", "haproxy")
        start = monotonic()
        async with asyncio.TaskGroup() as tasks:
            writers = [
                tasks.create_task(_write_until(conn, key, start + 30))
                for key, conn in enumerate(connections, 1)
            ]

        elapsed = monotonic() - start
        counts = [writer.result() for writer in writers]
        assert min(counts) > 0
        assert await owner.fetchval("SELECT sum(n) FROM probe_writes") == sum(counts)
        assert all(not conn.is_closed() for conn in connections)
        logs = _compose(cluster.project, "logs", "--no-color", "haproxy")
        downs = logs[len(before) :].count(" is DOWN")
        print(
            f"phase=sql_writes timeout={timeout} seconds={elapsed:.3f} "
            f"writes={sum(counts)} sessions={len(connections)} downs={downs}",
            flush=True,
        )
        assert downs == 0


@pytest.mark.skipif(
    os.getenv("GUILD_CRDB_PROBE_TIMEOUTS") != "1",
    reason="Run with just load-crdb-probe-timeouts",
)
def test_probe_timeouts(sql_cluster: SqlCluster, tmp_path: Path) -> None:
    for timeout in (2, 1, 1, 2):
        select_probe(sql_cluster, tmp_path, "combined", check_timeout=timeout)
        _wait_for_routes(sql_cluster)

        asyncio.run(_check_writes(sql_cluster, timeout))

        for delay in (0, 0.5):
            sleep(delay)
            asyncio.run(_check_silent_outage(sql_cluster, "drop"))
            sleep(delay)
            asyncio.run(_check_silent_outage(sql_cluster, "stall"))


async def _delayed_writer(
    conn: asyncpg.Connection, key: int, counts: list[int], stop: asyncio.Event
) -> float | None:
    try:
        while not stop.is_set():
            value = await conn.fetchval(
                "UPDATE delay_writes SET n = n + 1 WHERE id = $1 RETURNING n",
                key,
                timeout=10,
            )
            counts[key] += 1
            assert value == counts[key]
    except (asyncpg.ConnectionDoesNotExistError, ConnectionError):
        return monotonic()

    return None


@pytest.mark.skipif(
    os.getenv("GUILD_CRDB_DELAY") != "1",
    reason="Run with just load-crdb-delay",
)
@pytest.mark.parametrize("timeout", [1, 2])
async def test_delayed_gateway(
    sql_cluster: SqlCluster, tmp_path: Path, timeout: int
) -> None:
    select_probe(sql_cluster, tmp_path, "combined", check_timeout=timeout)
    await asyncio.to_thread(_wait_for_routes, sql_cluster)
    project = sql_cluster.project
    async with AsyncExitStack() as stack:
        connections = []
        hosts = []
        for _ in range(12):
            conn = await _connect(sql_cluster)
            stack.push_async_callback(conn.close, timeout=5)
            connections.append(conn)
            hosts.append(await _gateway(conn))

        slow = {i for i, host in enumerate(hosts) if host == "crdb-3"}
        assert len(slow) == 4
        owner = connections[hosts.index("crdb-1")]
        await owner.execute(
            "CREATE TABLE delay_writes (id INT PRIMARY KEY, n INT NOT NULL)"
        )
        await owner.execute(
            "INSERT INTO delay_writes SELECT i, 0 FROM generate_series(0, 11) AS t(i)"
        )
        before = _compose(project, "logs", "--no-color", "haproxy")
        counts = [0] * len(connections)
        stop = asyncio.Event()
        async with asyncio.TaskGroup() as tasks:
            writers = [
                tasks.create_task(_delayed_writer(conn, i, counts, stop))
                for i, conn in enumerate(connections)
            ]
            await asyncio.sleep(30)
            assert min(counts) > 0
            with delayed_sql_responses(sql_cluster, "crdb-3", 1300):
                start = monotonic()
                baseline = counts.copy()
                await asyncio.sleep(30)
                await asyncio.to_thread(
                    _compose,
                    project,
                    "exec",
                    "-T",
                    "crdb-3",
                    "cockroach",
                    "sql",
                    "--insecure",
                    "--host=127.0.0.1:26257",
                    "-e",
                    "SELECT 1",
                )
                await asyncio.sleep(max(0, start + 90 - monotonic()))
                stop.set()
                results = await asyncio.gather(*writers)
                during = _compose(project, "logs", "--no-color", "haproxy")

        closed = {i for i, result in enumerate(results) if result is not None}
        elapsed = [round(result - start, 3) for result in results if result is not None]
        progress = [n - previous for n, previous in zip(counts, baseline, strict=True)]
        changes = during[len(before) :]
        transitions = gateway_transitions(changes)
        for line in changes.splitlines():
            if "Server cockroach/" in line:
                print(f"phase=gateway_message {line}", flush=True)
        saved = await owner.fetch("SELECT id, n FROM delay_writes ORDER BY id")
        extra = [row["n"] - counts[row["id"]] for row in saved]
        print(
            f"phase=sql_delay timeout={timeout} transitions={transitions} closed={sorted(closed)} "
            f"slow={sorted(slow)} seconds={elapsed} writes={progress} extra={extra}",
            flush=True,
        )
        assert len(saved) == 12
        assert all(
            delta == 0 or (delta == 1 and i in closed) for i, delta in enumerate(extra)
        )
        assert all(n > 0 for i, n in enumerate(progress) if i not in closed)
        assert closed <= slow

        if timeout == 1:
            assert closed == slow
            assert transitions == [("crdb-3", "DOWN")]
            await asyncio.to_thread(_wait_for_gateway, sql_cluster, "UP", during)
        else:
            assert not closed
            assert not transitions

    await asyncio.to_thread(_wait_for_routes, sql_cluster)


async def _increment_probe(conn: asyncpg.Connection, key: int) -> None:
    result = await conn.execute(
        "UPDATE session_probe SET n = n + 1 WHERE id = $1", key, timeout=10
    )
    assert result == "UPDATE 1"


async def _finish_transaction(
    conn: asyncpg.Connection, key: int, hold: bool
) -> tuple[str, float]:
    start = monotonic()
    try:
        await _increment_probe(conn, key)
        if hold:
            await asyncio.sleep(5)
            if conn.is_closed():
                return "closed_before_commit", round(monotonic() - start, 3)

        await conn.execute("COMMIT", timeout=10)
        result = "committed"
    except TimeoutError:
        result = "timeout"
    except (asyncpg.ConnectionDoesNotExistError, ConnectionError):
        result = "disconnected"

    return result, round(monotonic() - start, 3)


@pytest.mark.skipif(
    os.getenv("GUILD_CRDB_SESSIONS") != "1",
    reason="Run with just load-crdb-sessions",
)
@pytest.mark.parametrize("shutdown", [True, False])
@pytest.mark.parametrize("delayed", [True, False])
async def test_gateway_sessions(
    sql_cluster: SqlCluster, tmp_path: Path, shutdown: bool, delayed: bool
) -> None:
    select_probe(sql_cluster, tmp_path, "combined", check_timeout=1, shutdown=shutdown)
    await _check_sessions(sql_cluster, shutdown, 1300 if delayed else None)


@pytest.mark.skipif(
    os.getenv("GUILD_CRDB_MEMBER") != "1",
    reason="Run with just load-crdb-member",
)
@pytest.mark.parametrize("delay", [1300, 4500, None])
async def test_default_gateway(sql_cluster: SqlCluster, delay: int | None) -> None:
    config = Path("docker_compose/haproxy/haproxy.cfg").read_text()
    assert "timeout check 2s" in config
    assert "on-marked-down shutdown-sessions" in config
    await _check_sessions(sql_cluster, True, delay, defaults=True)


async def _connection_time(cluster: SqlCluster) -> tuple[str, float]:
    start = monotonic()
    try:
        conn = await _connect(cluster)
    except (TimeoutError, ConnectionError, asyncpg.PostgresConnectionError) as error:
        return type(error).__name__, round(monotonic() - start, 3)

    conn.terminate()
    return "connected", round(monotonic() - start, 3)


async def _check_sessions(
    sql_cluster: SqlCluster,
    shutdown: bool,
    delay: int | None,
    *,
    defaults: bool = False,
) -> None:
    delayed = delay is not None
    exclude = not defaults or delay != 1300
    await asyncio.to_thread(_wait_for_routes, sql_cluster)
    async with AsyncExitStack() as stack:
        connections = []
        slow = set()
        for key in range(12):
            conn = await _connect(sql_cluster)
            stack.callback(conn.terminate)
            connections.append(conn)
            if await _gateway(conn) == "crdb-3":
                slow.add(key)

        assert len(slow) == 4
        held = set(sorted(slow)[2:]) if delayed else set()
        if delay == 4500:
            held = slow
        observer, inspector = [
            conn for i, conn in enumerate(connections) if i not in slow
        ][:2]
        await observer.execute(
            "CREATE TABLE session_probe (id INT PRIMARY KEY, n INT NOT NULL)"
        )
        await observer.execute(
            "INSERT INTO session_probe SELECT i, 0 FROM generate_series(0, 11) AS t(i)"
        )
        for key, conn in enumerate(connections):
            await conn.execute("BEGIN")
            await _increment_probe(conn, key)

        before = _compose(sql_cluster.project, "logs", "--no-color", "haproxy")
        with (
            delayed_sql_responses(sql_cluster, "crdb-3", delay)
            if delay is not None
            else unavailable_sql_port(sql_cluster, mode="stall")
        ):
            start = monotonic()
            async with asyncio.TaskGroup() as tasks:
                writers = [
                    tasks.create_task(_finish_transaction(conn, i, i in held))
                    for i, conn in enumerate(connections)
                ]
                fresh = (
                    [tasks.create_task(_connection_time(sql_cluster)) for _ in range(9)]
                    if defaults
                    else []
                )
                down = None
                if exclude:
                    await asyncio.to_thread(
                        _wait_for_gateway, sql_cluster, "DOWN", before
                    )
                    down = round(monotonic() - start, 3)
                    assert await _routes(sql_cluster) == {"crdb-1", "crdb-2"}

            results = [task.result() for task in writers]
            if fresh:
                probes = [task.result() for task in fresh]
                print(f"phase=sql_connect delay={delay} results={probes}", flush=True)
                assert sum(status == "connected" for status, _ in probes) >= 6
                if not exclude:
                    assert all(status == "connected" for status, _ in probes)
            assert all(
                status == "committed"
                for i, (status, _) in enumerate(results)
                if i not in slow
            )
            print(
                f"phase=sql_sessions shutdown={shutdown} delay={delay} down={down} "
                f"slow={[results[i] for i in sorted(slow)]}",
                flush=True,
            )
            for i in slow:
                connections[i].terminate()

            check_start = monotonic()
            pending = asyncio.create_task(
                observer.fetch("SELECT id, n FROM session_probe FOR UPDATE", timeout=75)
            )
            stack.callback(pending.cancel)
            await asyncio.wait([pending], timeout=2)
            waiting = await inspector.fetchval(
                "SELECT count(*) FROM crdb_internal.cluster_locks "
                "WHERE table_name = 'session_probe' AND NOT granted",
                timeout=5,
            )
            if not pending.done():
                await asyncio.wait([pending], timeout=8)

            blocked = not pending.done()
            during = _compose(sql_cluster.project, "logs", "--no-color", "haproxy")
            assert gateway_transitions(during[len(before) :]) == (
                [("crdb-3", "DOWN")] if exclude else []
            )

        restored = monotonic()
        print(
            f"phase=sql_locks waiting_at_2s={waiting} blocked_at_10s={blocked}",
            flush=True,
        )
        rows = await pending
        print(
            f"phase=sql_unlocked total={monotonic() - check_start:.3f} after_restore={monotonic() - restored:.3f}",
            flush=True,
        )
        assert len(rows) == 12
        if blocked:
            assert not shutdown and not delayed

        for row in rows:
            key = row["id"]
            if key not in slow:
                expected = "committed"
            elif not delayed:
                expected = "disconnected" if shutdown else "timeout"
            elif exclude and shutdown and key in held:
                expected = "closed_before_commit"
            else:
                expected = "committed"

            assert results[key][0] == expected
            assert row["n"] == 2 * int(expected == "committed")

        if exclude:
            await asyncio.to_thread(_wait_for_gateway, sql_cluster, "UP", during)

    await asyncio.to_thread(_wait_for_routes, sql_cluster)
