import asyncio
import os
from collections import Counter
from collections.abc import Iterator
from contextlib import AsyncExitStack
from dataclasses import replace
from math import ceil
from time import perf_counter
from unittest.mock import Mock, patch

import pytest
from asyncpg import Connection, ConnectionDoesNotExistError
from dishka import AsyncContainer
from sqlalchemy import event, func, select, text, update
from sqlalchemy.engine import ExceptionContext
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import is_serialization_conflict
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.inbox_lease import LeaseProcessor, phase
from tests.factories.inbox_search import SplitSearchProcessor
from tests.factories.observations import member_update
from tests.fixtures.sql_cluster import temporary_cluster
from tests.ioc.database import engine_provider

pytestmark = pytest.mark.skipif(
    os.getenv("GUILD_LOAD_TESTS") != "1", reason="Run with just load-lease"
)

SIZE = 128
COMMAND = InboxSubscription.COMMAND
EVIDENCE = InboxSubscription.EVIDENCE


if os.getenv("GUILD_LEASE_CLUSTER") == "1":

    @pytest.fixture(scope="session")
    def cockroach_url() -> Iterator[str]:
        with temporary_cluster() as cluster:
            yield f"cockroachdb+asyncpg://root@127.0.0.1:{cluster.port}/defaultdb"


@pytest.fixture
def shared_queue_database(queue_database: str) -> str:
    return queue_database


if os.getenv("GUILD_INBOX_SEARCH") == "1":
    MODES = ("inbox", "separate")
elif os.getenv("GUILD_LEASE_SEARCH") == "1":
    MODES = ("inbox", "direct", "split", "selective")
else:
    MODES = ("inbox", "lease", "direct")

PROFILES = ((1, 32), (4, 32), (4, 1)) if "lease" in MODES else ((4, 1), (4, 32))
TRIALS = 4 if "separate" in MODES else 3


@pytest.mark.parametrize(
    ("replicas", "guilds", "trial", "mode"),
    [
        (replicas, guilds, trial, mode)
        for replicas, guilds in PROFILES
        for trial in range(1, TRIALS + 1)
        for mode in MODES[(1 - trial) % len(MODES) :]
        + MODES[: (1 - trial) % len(MODES)]
    ],
)
async def test_mixed_lease_cost(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    replicas: int,
    guilds: int,
    trial: int,
    mode: str,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    items = []
    item = member_observed

    async with session.begin():
        for i in range(SIZE):
            item = replace(
                member_update(item),
                action="add",
                user_id=str(10000 + i),
                guild_id=str(20000 + i % guilds),
                joined_at=member_observed.observed_at,
                roles=member_observed.roles,
                discord_profile=member_observed.discord_profile,
                member_profile=member_observed.member_profile,
            )
            await inbox.add(item, subscription=COMMAND)
            items.append(item)

    samples: dict[InboxSubscription, list[float]] = {COMMAND: [], EVIDENCE: []}
    statements = empty = exhausted = pages = transactions = 0
    conflicts: Counter[str] = Counter()
    searches: Counter[str] = Counter()
    ready = asyncio.Event()
    barrier = asyncio.Barrier(2 * replicas + 1)
    finished = 0.0

    def count(_conn: object, _cursor: object, statement: str, *args: object) -> None:
        nonlocal statements, pages
        statements += 1

        if statement.startswith(
            "SELECT inbox_deliveries.id, inbox_deliveries.subscription"
        ):
            phase.set("claim")
        elif statement.startswith("SELECT") and "DISTINCT ON" in statement:
            pages += 1
            phase.set("search")
        elif statement.startswith("SELECT inbox_deliveries.id "):
            phase.set("search")
        elif statement.startswith("SAVEPOINT"):
            phase.set("handle")
        elif (
            statement.startswith("UPDATE inbox_deliveries") and phase.get() == "handle"
        ):
            phase.set("finish")

    def on_begin(_connection: object) -> None:
        nonlocal transactions
        transactions += 1

    def on_error(context: ExceptionContext) -> None:
        if getattr(context.original_exception, "sqlstate", None) == "40001":
            stage = phase.get()
            conflicts[stage] += 1

            if stage == "search":
                sql = context.statement or ""
                if "DISTINCT ON" in sql:
                    searches["page"] += 1
                elif "inbox_deliveries.queue_key =" in sql:
                    searches["head"] += 1
                elif "FROM inbox_deliveries" in sql:
                    searches["first"] += 1
                else:
                    searches["other"] += 1

    async def consume(app: AsyncContainer, kind: type[InboxProcessor]) -> None:
        nonlocal finished, empty, exhausted
        async with app() as request:
            subscription = (await request.get(kind)).subscription

        timings = samples[subscription]
        await barrier.wait()
        await ready.wait()

        while len(timings) < SIZE:
            before = perf_counter()
            try:
                async with app() as request:
                    processor = await request.get(kind)

                    phase.set("search")

                    if mode in ("inbox", "separate"):
                        processor = SplitSearchProcessor(
                            processor._inbox,
                            processor._transactional_manager,
                            processor._handle,
                            processor._reader,
                            selector=processor.selector,
                            subscription=subscription,
                            _retry=processor._retry,
                            split=mode == "separate",
                        )
                    else:
                        processor = LeaseProcessor.from_processor(
                            processor,
                            await request.get(AsyncSession),
                            direct=mode != "lease",
                            split=mode == "split",
                            selective=mode == "selective",
                        )

                    status = await processor.process_with_recovery(delay_ms=2000)

            except DBAPIError as error:
                if not is_serialization_conflict(error):
                    raise

                exhausted += 1
                await asyncio.sleep(2)
                continue

            if status is None:
                empty += 1
                await asyncio.sleep(0.5)
                continue

            assert status == MessageStatus.PROCESSED
            finished = perf_counter()
            timings.append(1000 * (finished - before))

    async with AsyncExitStack() as stack:
        apps = []
        for _ in range(replicas):
            engine = create_async_engine(
                migration_engine.url, pool_size=4, max_overflow=0, pool_pre_ping=True
            )
            stack.push_async_callback(engine.dispose)

            async with engine.connect(), engine.connect():
                pass

            event.listen(engine.sync_engine, "begin", on_begin)
            event.listen(engine.sync_engine, "before_cursor_execute", count)
            event.listen(engine.sync_engine, "handle_error", on_error)
            apps.append(
                await stack.enter_async_context(
                    create_container(engine_provider(engine))
                )
            )

        async with asyncio.timeout(90), asyncio.TaskGroup() as group:
            for app in apps:
                group.create_task(consume(app, InboxProcessor))
                group.create_task(consume(app, EvidenceInboxProcessor))

            await barrier.wait()
            start = perf_counter()
            ready.set()

    duration = finished - start
    row = InboxDeliveryModel
    async with session.begin():
        deliveries = (await session.scalars(select(row))).all()
        assert len(deliveries) == 2 * SIZE
        assert all(
            d.status == MessageStatus.PROCESSED
            and d.failure_count == 0
            and d.next_attempt_at is None
            for d in deliveries
        )
        assert {(d.subscription, d.event_id) for d in deliveries} == {
            (sub, item.event_id) for sub in samples for item in items
        }
        observations = await session.scalars(select(DomainEventModel.observation_id))
        assert set(observations) == {item.observation_id for item in items}
        assert (
            await session.scalar(select(func.count(OutboxMessageModel.id))) == 5 * SIZE
        )
        types = Counter(await session.scalars(select(DomainEventModel.event_type)))

    assert types == {
        "guild.member.role_discovered": 2 * SIZE,
        "guild.member_evidence.join_time_observed": SIZE,
        "guild.member.joined": SIZE,
        "guild.member.profile_changed": SIZE,
        "discord.profile.discovered": SIZE,
    }
    assert all(len(values) == SIZE for values in samples.values())

    def p95(subscription: InboxSubscription) -> float:
        return sorted(samples[subscription])[ceil(SIZE * 0.95) - 1]

    print(
        f"replicas={replicas} guilds={guilds} trial={trial} mode={mode} "
        f"rate={2 * SIZE / duration:.2f} seconds={duration:.3f} "
        f"command95={p95(COMMAND):.2f} evidence95={p95(EVIDENCE):.2f} "
        f"sql={statements} conflicts={conflicts.total()} empty={empty} exhausted={exhausted} "
        f"search={conflicts['search']} claim={conflicts['claim']} reserve={conflicts['reserve']} "
        f"resume={conflicts['resume']} handle={conflicts['handle']} finish={conflicts['finish']} "
        f"release={conflicts['release']} page={searches['page']} first={searches['first']} "
        f"head={searches['head']} other={searches['other']} "
        f"pages={pages} transactions={transactions}",
        flush=True,
    )


@pytest.mark.parametrize("direct", [False, True])
async def test_lease_after_exhausted_resume(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    direct: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    attempts = 0

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)

    async def conflict(event: BaseIntegrationEvent) -> None:
        nonlocal attempts
        assert event == member_observed
        attempts += 1
        await session.execute(text("SELECT crdb_internal.force_retry('1h'::INTERVAL)"))

    stalled = LeaseProcessor.from_processor(
        replace(processor, _handle=conflict), session, direct=direct
    )
    with (
        patch.object(
            stalled._inbox, "try_first", wraps=stalled._inbox.try_first
        ) as claim,
        pytest.raises(DBAPIError) as raised,
    ):
        await stalled.process_next()

    claim.assert_awaited_once()

    assert is_serialization_conflict(raised.value)
    assert attempts == processor._retry._settings.max_attempts
    row = InboxDeliveryModel

    async with session.begin():
        delivery = (await session.scalars(select(row))).one()
        assert delivery.status == MessageStatus.PENDING
        assert delivery.next_attempt_at is None
        assert delivery.failure_count == 0

    recovered = LeaseProcessor.from_processor(processor, session, direct=direct)
    assert await recovered.process_next() == MessageStatus.PROCESSED
    assert await recovered.process_next() is None


async def test_selective_lease_only_covers_repeat_timeout(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    row = InboxDeliveryModel
    observed: list[BaseIntegrationEvent | None] = []

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)

    async def stalled(event: BaseIntegrationEvent) -> None:
        assert event == member_observed

        async with asyncio.timeout(0.1):
            await session.execute(text("SELECT pg_sleep(2)"))

    for _ in range(2):
        processor.selector.reset()
        worker = LeaseProcessor.from_processor(
            replace(processor, _handle=stalled), session, direct=True, selective=True
        )
        save = worker._inbox.defer_selected

        async def competing_poll(
            *, delay_ms: int, error_code: str, count_failure: bool
        ) -> DeferralOutcome:
            async with (
                create_container(engine_provider(migration_engine)) as app,
                app() as request,
            ):
                other = await request.get(Inbox)
                db = await request.get(AsyncSession)

                async with db.begin() as attempt:
                    observed.append(await other.get_next_pending(subscription=COMMAND))
                    await attempt.rollback()

            return await save(
                delay_ms=delay_ms, error_code=error_code, count_failure=count_failure
            )

        with patch.object(worker._inbox, "defer_selected", competing_poll):
            assert (
                await worker.process_with_recovery(delay_ms=2000)
                is DeferralOutcome.SAVED
            )

        async with session.begin():
            delivery = (await session.scalars(select(row))).one()
            assert delivery.last_error_code == "query_timeout"
            assert delivery.failure_count == 0
            assert delivery.next_attempt_at is not None
            await session.execute(update(row).values(next_attempt_at=func.now()))

    assert observed == [member_observed, None]


async def test_ambiguous_resume_keeps_reservation(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)

    async def ambiguous(event: BaseIntegrationEvent) -> None:
        raise DBAPIError(None, None, Mock(sqlstate="40003"))

    worker = LeaseProcessor.from_processor(
        replace(processor, _handle=ambiguous), session, direct=True
    )

    with pytest.raises(DBAPIError) as raised:
        await worker.process_with_recovery(delay_ms=2000)

    assert getattr(raised.value.orig, "sqlstate", None) == "40003"

    async with session.begin():
        assert await inbox.get_next_pending(subscription=COMMAND) is None
        assert (
            await session.scalar(select(InboxDeliveryModel.next_attempt_at)) is not None
        )


async def test_expired_owner_cannot_release_another_reservation(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    row = InboxDeliveryModel

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)

    async def conflict(event: BaseIntegrationEvent) -> None:
        assert event == member_observed
        raise DBAPIError(None, None, Mock(sqlstate="40001"))

    worker = LeaseProcessor.from_processor(
        replace(processor, _handle=conflict), session, direct=True
    )
    release = worker._release

    async def replace_owner() -> bool:
        async with migration_engine.begin() as connection:
            await connection.execute(
                update(row).values(
                    next_attempt_at=func.now() + text("INTERVAL '1 minute'")
                )
            )

        return await release()

    with (
        patch.object(worker, "_release", replace_owner),
        pytest.raises(DBAPIError) as raised,
    ):
        await worker.process_next()

    assert is_serialization_conflict(raised.value)

    async with session.begin():
        assert await session.scalar(
            select(row.next_attempt_at > func.now() + text("INTERVAL '40 seconds'"))
        )


@pytest.mark.parametrize("committed", [False, True])
async def test_resume_connection_lost_at_commit(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    committed: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    worker = LeaseProcessor.from_processor(processor, session, direct=True)
    row = InboxDeliveryModel

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)

    execute = Connection.execute
    commits = 0

    async def interrupt(
        connection: Connection, query: str, *args: object, timeout: float | None = None
    ) -> str:
        nonlocal commits
        if query == "COMMIT;":
            commits += 1

            if commits == 2:
                if committed:
                    await execute(connection, query, *args, timeout=timeout)

                connection.terminate()
                raise ConnectionDoesNotExistError(
                    "connection was closed in the middle of operation"
                )

        return await execute(connection, query, *args, timeout=timeout)

    with patch.object(Connection, "execute", interrupt), pytest.raises(DBAPIError):
        await worker.process_with_recovery(delay_ms=2000)

    assert commits == 2

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        db = await request.get(AsyncSession)
        consumer = await request.get(InboxProcessor)

        async with db.begin():
            delivery = (await db.scalars(select(row))).one()
            count = await db.scalar(select(func.count(OutboxMessageModel.id)))

            if committed:
                assert delivery.status == MessageStatus.PROCESSED
                assert delivery.next_attempt_at is None
                assert count == 5
            else:
                assert delivery.status == MessageStatus.PENDING
                assert delivery.next_attempt_at is not None
                assert count == 0

        assert await consumer.process_next() is None

        if not committed:
            async with db.begin():
                await db.execute(update(row).values(next_attempt_at=func.now()))

            assert await consumer.process_next() == MessageStatus.PROCESSED

        async with db.begin():
            assert await db.scalar(select(func.count(OutboxMessageModel.id))) == 5
