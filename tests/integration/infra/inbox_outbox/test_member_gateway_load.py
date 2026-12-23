import asyncio
import os
from collections import Counter
from contextlib import nullcontext
from dataclasses import replace
from time import monotonic
from typing import Literal
from uuid import UUID

import pytest
from asyncpg import Connection, ConnectionDoesNotExistError
from dishka import AsyncContainer
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.commands import InboxRunner
from src.bootstrap.ioc.container import create_container
from src.domain.event.member import GuildMemberProfileChangedDomainEvent
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    ObservedMemberProfile,
    ObservedProfileText,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.settings import CockroachSettings
from tests.factories.observations import member_update
from tests.fixtures.member_candidates import (
    CandidateSearch,
    prepare_candidates,
    read_candidates,
)
from tests.fixtures.member_isolation import MemberIsolationTrace, isolated_events
from tests.fixtures.member_recovery import MemberRecoveryTrace
from tests.fixtures.member_refill import count_queries, install_refill
from tests.fixtures.sql_cluster import SqlCluster
from tests.fixtures.sql_outage import delayed_sql_responses, unavailable_sql_port
from tests.ioc.database import engine_provider, inbox_settings

pytestmark = [
    pytest.mark.migrated_queue,
    pytest.mark.skipif(
        os.getenv("GUILD_CRDB_MEMBER") != "1", reason="Run with just load-crdb-member"
    ),
]


@pytest.fixture
def cockroach_url(sql_cluster: SqlCluster) -> str:
    return f"cockroachdb+asyncpg://root@127.0.0.1:{sql_cluster.port}/defaultdb"


async def _verify_history(
    session: AsyncSession, events: list[GuildMemberObservedIntegrationEvent]
) -> None:
    async with session.begin():
        deliveries = (await session.scalars(select(InboxDeliveryModel))).all()
        assert len(deliveries) == len(events)
        assert {row.event_id for row in deliveries} == {
            item.event_id for item in events
        }
        guilds = {item.guild_id for item in events}
        assert {row.queue_key for row in deliveries} == guilds
        assert all(
            row.status == MessageStatus.PROCESSED and row.failure_count == 0
            for row in deliveries
        )

        changes = (
            await session.scalars(
                select(DomainEventModel)
                .where(
                    DomainEventModel.event_type
                    == GuildMemberProfileChangedDomainEvent.event_name
                )
                .order_by(DomainEventModel.aggregate_version)
            )
        ).all()
        snapshots = (
            await session.scalars(
                select(OutboxMessageModel)
                .where(OutboxMessageModel.event_type == "guild.member.snapshot")
                .order_by(OutboxMessageModel.aggregate_version)
            )
        ).all()
        assert len(changes) == len(snapshots) == len(events)
        assert len({row.aggregate_id for row in changes}) == len(guilds)

        for guild in guilds:
            expected = [
                item.observation_id for item in events if item.guild_id == guild
            ]
            history = [row for row in changes if row.observation_id in expected]
            published = [row for row in snapshots if row.payload["guild_id"] == guild]

            assert [row.observation_id for row in history] == expected
            assert len({row.aggregate_id for row in history}) == 1
            assert [row.aggregate_version for row in published] == [
                row.aggregate_version for row in history
            ]
            assert [row.payload["nickname"] for row in published] == [
                "Alice",
                *[f"member-{i}" for i in range(1, len(expected))],
            ]

        assert await session.scalar(select(func.count(OutboxMessageModel.id))) == len(
            events
        ) + 4 * len(guilds)


def _scenarios() -> list[tuple[str, str]]:
    if os.getenv("GUILD_CRDB_REFILL") == "1":
        return [
            ("written", mode)
            for mode in ("once", "refill", "paged", "expired", "refill")
        ]

    if os.getenv("GUILD_CRDB_CANDIDATES") == "1":
        return [
            ("written", mode)
            for mode in ("direct", "known", "page", "snapshot", "snapshot", "known")
        ]

    if os.getenv("GUILD_CRDB_ISOLATION") == "1":
        faults = [
            "control",
            "lock",
            "processing",
            "written",
            "drop",
            "written",
            "processing",
            "lock",
            "drop",
        ]
    elif os.getenv("GUILD_CRDB_RECOVERY") == "1":
        faults = ["control", "drop", "probe", "limited", "drop", "limited", "control"]
    else:
        faults = ["short", "slow", "drop", "stall"]

    return [(fault, "default") for fault in faults]


@pytest.mark.parametrize(("fault", "search"), _scenarios())
async def test_member_gateway(
    search: CandidateSearch,
    fault: Literal[
        "short",
        "slow",
        "drop",
        "stall",
        "control",
        "probe",
        "limited",
        "lock",
        "processing",
        "written",
    ],
    sql_cluster: SqlCluster,
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    late = search in ("once", "refill", "paged", "expired")
    isolation = None
    if search != "default" or os.getenv("GUILD_CRDB_ISOLATION") == "1":
        events = isolated_events(member_observed, guilds=4 if late else 3)
        if search == "paged":
            events[-2:] = [replace(item, guild_id="10") for item in events[-2:]]
        isolation = MemberIsolationTrace()
        isolation.install(monkeypatch, events, fault)
    else:
        events = [member_observed]
        for i in range(1, 24):
            events.append(
                replace(
                    member_update(events[-1]),
                    member_profile=ObservedMemberProfile(
                        nickname=ObservedProfileText(value=f"member-{i}")
                    ),
                )
            )

    async with session.begin():
        for item in events[:-2] if late else events:
            await inbox.add(item, subscription=InboxSubscription.COMMAND)

    if search != "default":
        await asyncio.sleep(1.2)

    target = events[0 if isolation else 9].event_id
    trace = MemberRecoveryTrace() if os.getenv("GUILD_CRDB_RECOVERY") == "1" else None
    if trace is not None:
        await trace.track_claims(session, target, monkeypatch)

    mark = SQLAlchemyInboxAdapter.mark_as_processed
    execute = Connection.execute
    selected: object | None = None
    gateway = ""
    attempts: Counter[UUID] = Counter()
    finished = asyncio.Event()
    outcome = ""

    async def identify(
        self: SQLAlchemyInboxAdapter, event_id: UUID, *, subscription: InboxSubscription
    ) -> None:
        nonlocal selected, gateway
        await mark(self, event_id, subscription=subscription)
        attempts[event_id] += 1
        if event_id != target or attempts[event_id] != 1:
            return

        if trace is not None:
            try:
                await trace.label(self._session, limited=fault == "limited")
            except Exception:
                finished.set()
                raise
        gateway = str(
            await self._session.scalar(
                text(
                    "SELECT split_part(address, ':', 1) FROM crdb_internal.gossip_nodes "
                    "WHERE node_id = crdb_internal.node_id()"
                )
            )
        )
        connection = await self._session.connection()
        selected = (await connection.get_raw_connection()).driver_connection

    async def inject(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal selected, outcome
        if connection is not selected or query != "COMMIT;":
            return await execute(connection, query, *args, timeout=timeout)

        selected = None
        start = monotonic()
        if fault in ("control", "lock", "processing", "written"):
            outage = nullcontext()
        elif fault in ("short", "slow"):
            outage = delayed_sql_responses(
                sql_cluster, gateway, 1300 if fault == "short" else 4500
            )
        else:
            outage = unavailable_sql_port(
                sql_cluster, host=gateway, mode="stall" if fault == "stall" else "drop"
            )

        try:
            with outage:
                if isolation is not None:
                    isolation.start()
                    if fault == "written":
                        await asyncio.sleep(6 if late else 4)
                        isolation.trace.record("released")
                outcome = await execute(connection, query, *args, timeout=timeout)
                return outcome
        except (ConnectionDoesNotExistError, ConnectionError, TimeoutError) as error:
            outcome = type(error).__name__
            raise
        finally:
            print(
                f"phase=member_commit fault={fault} host={gateway} outcome={outcome} seconds={monotonic() - start:.3f}",
                flush=True,
            )
            if isolation is not None:
                isolation.trace.record("commit_result")
            if trace is not None:
                trace.origin = monotonic()
            finished.set()

    monkeypatch.setattr(SQLAlchemyInboxAdapter, "mark_as_processed", identify)
    monkeypatch.setattr(Connection, "execute", inject)
    settings = CockroachSettings(
        host="127.0.0.1",
        database=str(migration_engine.url.database),
        user="root",
        port=sql_cluster.port,
    )
    stop = asyncio.Event()
    workers = 3 if search == "default" else 2
    barrier = asyncio.Barrier(workers)

    async def run(index: int) -> None:
        engine = CockroachEngineFactory(_settings=settings).create()
        if trace is not None:
            trace.track_pool(engine, monkeypatch)
        if isolation is not None:
            isolation.trace.track_pool(engine, monkeypatch)
        try:
            async with create_container(engine_provider(engine)) as app:
                known = None
                if search == "known" and index:
                    known = await read_candidates(app, historical=False)
                    assert [key.queue_key for _, key in known.heads] == [
                        "11",
                        "12",
                        "13",
                    ]

                await barrier.wait()
                if isolation is not None and index:
                    await isolation.ready.wait()
                    isolation.trace.record(f"runner_{index}")
                    if late:
                        count_queries(engine, isolation.trace)
                    if search == "once":
                        await prepare_candidates(app, "snapshot", isolation.trace, None)
                    elif late:
                        await install_refill(app, search, isolation.trace, monkeypatch)
                    elif search != "default":
                        await prepare_candidates(app, search, isolation.trace, known)

                settings_runner = inbox_settings()
                if late:
                    settings_runner = replace(settings_runner, idle_interval_ms=500)
                await InboxRunner(app=app, settings=settings_runner).run(stop)
        finally:
            await engine.dispose()

    async def completed_count() -> int:
        async with session.begin():
            count = await session.scalar(
                select(func.count(InboxDeliveryModel.id)).where(
                    InboxDeliveryModel.status == MessageStatus.PROCESSED
                )
            )
            assert count is not None
            return count

    retry = TransactionRetry()
    async with asyncio.timeout(120), asyncio.TaskGroup() as group:
        for index in range(workers):
            group.create_task(run(index))
        if late and isolation is not None:
            while not {"12_update", "13_update"} <= isolation.trace.milestones.keys():
                await asyncio.sleep(0.01)

            async with session.begin():
                for item in events[-2:]:
                    await inbox.add(item, subscription=InboxSubscription.COMMAND)
            isolation.trace.record("insert_d")

        await finished.wait()
        assert outcome
        await migration_engine.dispose()
        start = monotonic()
        if trace is not None:
            trace.record("disposed")
            group.create_task(trace.watch(migration_engine, stop))
            if fault == "probe":
                group.create_task(trace.check_lock(migration_engine))
        while True:
            completed = await retry.run(completed_count)
            if trace is not None and completed >= 10:
                trace.record("target_visible")
            if completed == len(events):
                break
            await asyncio.sleep(0.1)
        if trace is not None:
            trace.record("drained")
        stop.set()

    if isolation is not None:
        if search != "default":
            print(f"phase=candidate_search search={search}", flush=True)

        isolation.report(events)
        if search != "default":
            times = isolation.trace.milestones
            assert times["runner_1"] < times["released"]
            if late:
                assert (
                    max(times["12_update"], times["13_update"])
                    < times["insert_d"]
                    < times["released"]
                )
                if search != "once":
                    assert (
                        times["insert_d"]
                        < times[f"{events[-1].guild_id}_add"]
                        < times[f"{events[-1].guild_id}_update"]
                        < times["released"]
                    )
                    assert isolation.trace.samples["refill_errors"] == 0
                    assert isolation.trace.samples["idle"] >= 2
                    assert isolation.trace.samples["resumed"] > 0
                    assert isolation.trace.samples["early_poll"] == 0
                    if search == "paged":
                        assert isolation.trace.samples["skips"] > 0
            if search == "known":
                assert times["12_add"] < times["released"]
                assert times["13_add"] < times["released"]

        if fault in ("lock", "processing"):
            times = isolation.trace.milestones
            assert (
                max(times["runner_1"], times["runner_2"])
                < times["released"]
                < times["commit_result"]
            )
    if trace is not None:
        trace.report()
    print(
        f"phase=member_drain fault={fault} deliveries={completed} attempts={attempts[target]} total={attempts.total()} seconds={monotonic() - start:.3f}",
        flush=True,
    )
    assert (outcome == "COMMIT") == (
        fault in ("control", "short", "slow", "lock", "processing", "written")
    )
    assert attempts[target] == (2 if fault in ("drop", "probe", "limited") else 1)
    await _verify_history(session, events)
