import asyncio
from dataclasses import replace
from datetime import timedelta

import pytest
from dishka import AsyncContainer
from sqlalchemy import Select, delete, func, insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    ProcessingBarrier,
    QuarantineEntry,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.base import BaseModel
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from tests.factories.barrier_guard import Guard, acquire, finish, prepare_progress
from tests.factories.barrier_queue import add_barriers, plan_tables, prepare_queue
from tests.factories.guild_barrier import GuildBarrierProbe, Search
from tests.factories.observations import member_update
from tests.factories.quarantine_record import kafka_record

SUBSCRIPTIONS = (InboxSubscription.COMMAND, InboxSubscription.EVIDENCE)


def observation(
    source: GuildMemberObservedIntegrationEvent,
    guild: str,
    position: int,
    delay: int,
) -> GuildMemberObservedIntegrationEvent:
    timestamp = source.observed_at + timedelta(seconds=delay)
    return replace(
        member_update(source),
        guild_id=guild,
        stream_position=position,
        observed_at=timestamp,
        accurate_at=timestamp,
        joined_at=source.observed_at,
        source_key=f"{guild}:{position}",
    )


async def block(
    quarantine: Quarantine, offset: int, position: int | None, *guilds: str
) -> QuarantineEntry:
    return await quarantine.register(
        replace(kafka_record(), offset=offset),
        error_code="inbox_message_conflict",
        barriers=tuple(
            ProcessingBarrier(
                scope=BarrierScope.GUILD,
                guild_id=guild,
                first_blocked_position=position,
            )
            for guild in guilds
        ),
    )


@pytest.mark.parametrize("strategy", list(Search))
async def test_two_guilds_and_late_replacement(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    strategy: Search,
) -> None:
    a100 = observation(member_observed, "11", 100, 1)
    b70 = observation(member_observed, "22", 70, 2)
    a102 = observation(member_observed, "11", 102, 3)
    b71 = observation(member_observed, "22", 71, 4)
    a101 = observation(member_observed, "11", 101, 5)
    a103 = observation(member_observed, "11", 103, 6)
    row = InboxDeliveryModel
    barrier = InboxProcessingBarrierModel

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        inbox = await scope.get(Inbox)
        quarantine = await scope.get(Quarantine)
        probe = GuildBarrierProbe(session=session)

        async def process(
            item: GuildMemberObservedIntegrationEvent, subscription: InboxSubscription
        ) -> None:
            identity = await probe.claim(item.guild_id, subscription)
            assert identity == item.event_id

            await session.execute(
                update(row)
                .where(row.subscription == subscription, row.event_id == identity)
                .values(status=MessageStatus.PROCESSED)
            )

        async with session.begin():
            for item in (a100, b70, a102, b71, a103):
                await inbox.add(item, subscription=InboxSubscription.COMMAND)

            first = await block(quarantine, 2, 101, "11")
            second = await block(quarantine, 6, 103, "11")

        async with session.begin():
            for subscription in SUBSCRIPTIONS:
                assert await probe.candidates(subscription, strategy) == ["11", "22"]
                await process(a100, subscription)
                assert await probe.candidates(subscription, strategy) == ["22"]
                assert await probe.claim("11", subscription) is None
                await process(b70, subscription)
                await process(b71, subscription)
                assert not await probe.candidates(subscription, strategy)

        async with session.begin():
            await inbox.add(a101, subscription=InboxSubscription.COMMAND)
            assert await probe.claim("11", InboxSubscription.COMMAND) is None
            await quarantine.admit(first, event=a101)

        async with session.begin():
            for subscription in SUBSCRIPTIONS:
                assert await probe.candidates(subscription, strategy) == ["11"]
                await process(a101, subscription)
                assert await probe.claim("11", subscription) is None

            await session.execute(
                delete(barrier).where(barrier.quarantine_id == first.id)
            )

        async with session.begin():
            for subscription in SUBSCRIPTIONS:
                await process(a102, subscription)
                assert await probe.claim("11", subscription) is None

            assert await session.scalar(select(barrier.quarantine_id)) == second.id


@pytest.mark.parametrize("strategy", list(Search))
async def test_cached_candidate_after_other_replica_blocks(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    strategy: Search,
) -> None:
    async with checkpoint_app() as worker, checkpoint_app() as consumer:
        session = await worker.get(AsyncSession)
        other = await consumer.get(AsyncSession)
        inbox = await worker.get(Inbox)
        quarantine = await consumer.get(Quarantine)
        probe = GuildBarrierProbe(session=session)

        async with session.begin():
            for guild in ("11", "22", "33"):
                await inbox.add(
                    observation(member_observed, guild, 102, 1),
                    subscription=InboxSubscription.COMMAND,
                )
            cached = await probe.candidates(InboxSubscription.COMMAND, strategy)
            assert set(cached) == {"11", "22", "33"}

        async with other.begin():
            await block(quarantine, 1, None, "11", "22")

        async with session.begin():
            for subscription in SUBSCRIPTIONS:
                assert await probe.candidates(subscription, strategy) == ["33"]
                for guild in cached:
                    identity = await probe.claim(guild, subscription)
                    assert (identity is not None) == (guild == "33")


@pytest.mark.parametrize("status", [MessageStatus.PROCESSING, MessageStatus.PENDING])
async def test_busy_or_deferred_predecessor_cannot_be_bypassed(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    status: MessageStatus,
) -> None:
    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        inbox = await scope.get(Inbox)
        quarantine = await scope.get(Quarantine)
        probe = GuildBarrierProbe(session=session)
        earlier = observation(member_observed, "11", 102, 1)
        replacement = observation(member_observed, "11", 101, 2)

        async with session.begin():
            for item in (earlier, replacement):
                await inbox.add(item, subscription=InboxSubscription.COMMAND)

            entry = await block(quarantine, 1, 101, "11")
            await quarantine.admit(entry, event=replacement)
            await session.execute(
                update(InboxDeliveryModel)
                .where(InboxDeliveryModel.event_id == earlier.event_id)
                .values(
                    status=status,
                    next_attempt_at=func.now() + timedelta(days=1)
                    if status == MessageStatus.PENDING
                    else None,
                )
            )

        async with session.begin():
            for subscription in SUBSCRIPTIONS:
                assert await probe.claim("11", subscription) is None


@pytest.mark.parametrize("guarded", [False, True])
async def test_register_during_inflight_claim(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    guarded: bool,
) -> None:
    async with checkpoint_app() as worker, checkpoint_app() as consumer:
        session = await worker.get(AsyncSession)
        other = await consumer.get(AsyncSession)
        inbox = await worker.get(Inbox)
        quarantine = await consumer.get(Quarantine)
        probe = GuildBarrierProbe(session=session)
        pending = observation(member_observed, "11", 102, 3)

        async with session.begin():
            connection = await session.connection()
            await connection.run_sync(
                BaseModel.metadata.create_all,
                tables=[
                    BaseModel.metadata.tables[DirectoryProgressModel.__tablename__]
                ],
            )
            await session.execute(
                insert(DirectoryProgressModel),
                [
                    {"guild_id": guild, "applied_position": 100}
                    for guild in ("11", "22")
                ],
            )
            await inbox.add(pending, subscription=InboxSubscription.COMMAND)

        def guard(guild: str) -> Select:
            return (
                select(DirectoryProgressModel.applied_position)
                .where(DirectoryProgressModel.guild_id == guild)
                .with_for_update(nowait=True)
            )

        async with session.begin():
            if guarded:
                assert await session.scalar(guard("11")) == 100

            assert (
                await probe.claim("11", InboxSubscription.COMMAND) == pending.event_id
            )

            if guarded:
                async with other.begin():
                    assert await other.scalar(guard("22")) == 100

                with pytest.raises(DBAPIError) as failure:
                    async with other.begin():
                        await other.scalar(guard("11"))

                assert getattr(failure.value.orig, "sqlstate", None) == "55P03"
            else:
                async with other.begin():
                    await block(quarantine, 2, 101, "11")

            await session.execute(
                update(InboxDeliveryModel)
                .where(
                    InboxDeliveryModel.subscription == InboxSubscription.COMMAND,
                    InboxDeliveryModel.event_id == pending.event_id,
                )
                .values(status=MessageStatus.PROCESSED)
            )

        if guarded:
            async with other.begin():
                assert await other.scalar(guard("11")) == 100
                await block(quarantine, 2, 101, "11")

                with pytest.raises(DBAPIError) as blocked:
                    async with session.begin():
                        await session.scalar(guard("11"))

                assert getattr(blocked.value.orig, "sqlstate", None) == "55P03"

        async with session.begin():
            if guarded:
                assert await session.scalar(guard("11")) == 100
            assert (
                await session.scalar(
                    select(InboxDeliveryModel.status).where(
                        InboxDeliveryModel.subscription == InboxSubscription.COMMAND
                    )
                )
                == MessageStatus.PROCESSED
            )
            assert await probe.claim("11", InboxSubscription.EVIDENCE) is None


async def test_indexed_position_and_payload_agree(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
) -> None:
    await prepare_queue(migration_engine, 24)
    await add_barriers(migration_engine, 1, 8)

    async with checkpoint_app() as scope:
        session = await scope.get(AsyncSession)
        for projected in (False, True):
            probe = GuildBarrierProbe(session=session, projected=projected)
            assert await plan_tables(
                migration_engine, probe.page(InboxSubscription.COMMAND, filtered=True)
            )
            for subscription in SUBSCRIPTIONS:
                for strategy in Search:
                    async with session.begin():
                        assert await probe.candidates(subscription, strategy) == [
                            str(index) for index in range(9, 25)
                        ]
                        assert await probe.claim("1", subscription) is None
                        assert await probe.claim("9", subscription) is not None


async def test_guard_revision_rejects_late_completion(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    async with checkpoint_app() as worker, checkpoint_app() as consumer:
        session = await worker.get(AsyncSession)
        other = await consumer.get(AsyncSession)
        inbox = await worker.get(Inbox)
        quarantine = await consumer.get(Quarantine)
        probe = GuildBarrierProbe(session=session)
        pending = observation(member_observed, "11", 102, 3)
        deliveries = InboxDeliveryModel

        async with session.begin():
            await session.execute(
                text(
                    "CREATE TABLE barrier_guard (guild_id STRING PRIMARY KEY, revision INT8 NOT NULL)"
                )
            )
            await session.execute(text("INSERT INTO barrier_guard VALUES ('11', 0)"))
            await inbox.add(pending, subscription=InboxSubscription.COMMAND)

        attempts = 0

        async def process() -> None:
            nonlocal attempts
            attempts += 1

            async with session.begin():
                revision = await session.scalar(
                    text("SELECT revision FROM barrier_guard WHERE guild_id = '11'")
                )
                selected = await probe.claim("11", InboxSubscription.COMMAND)

                if attempts > 1:
                    assert revision == 1
                    assert selected is None
                    return

                assert revision == 0
                assert selected == pending.event_id

                async with other.begin():
                    await block(quarantine, 2, 101, "11")
                    await other.execute(
                        text(
                            "UPDATE barrier_guard SET revision = revision + 1 WHERE guild_id = '11'"
                        )
                    )

                await session.execute(
                    update(deliveries)
                    .where(
                        deliveries.subscription == InboxSubscription.COMMAND,
                        deliveries.event_id == selected,
                    )
                    .values(status=MessageStatus.PROCESSED)
                )

                updated = await session.scalar(
                    text("""
                    UPDATE barrier_guard SET revision = revision + 1
                    WHERE guild_id = '11' AND revision = :revision RETURNING revision
                """),
                    {"revision": revision},
                )
                assert updated == revision + 1

        await TransactionRetry().run(process)
        assert attempts == 2

        async with session.begin():
            assert (
                await session.scalar(
                    select(deliveries.status).where(
                        deliveries.subscription == InboxSubscription.COMMAND
                    )
                )
                == MessageStatus.PENDING
            )


@pytest.mark.parametrize("scope", [BarrierScope.PARTITION, BarrierScope.STREAM])
async def test_unknown_guild_cannot_bypass_broad_barrier(
    checkpoint_app: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    scope: BarrierScope,
) -> None:
    async with checkpoint_app() as request:
        session = await request.get(AsyncSession)
        inbox = await request.get(Inbox)
        quarantine = await request.get(Quarantine)
        probe = GuildBarrierProbe(session=session)

        async with session.begin():
            await inbox.add(
                observation(member_observed, "11", 100, 1),
                subscription=InboxSubscription.COMMAND,
            )
            await quarantine.register(
                kafka_record(),
                error_code="unknown_guild",
                barriers=(ProcessingBarrier(scope=scope),),
            )

        async with session.begin():
            for subscription in SUBSCRIPTIONS:
                for strategy in Search:
                    assert not await probe.candidates(subscription, strategy)
                assert await probe.claim("11", subscription) is None


@pytest.mark.parametrize("strategy", list(Guard))
async def test_first_guard_concurrency(
    checkpoint_app: AsyncContainer, migration_engine: AsyncEngine, strategy: Guard
) -> None:
    await prepare_progress(migration_engine)

    async def write(first: str, second: str, *, advance: bool) -> None:
        async with checkpoint_app() as scope:
            session = await scope.get(AsyncSession)

            async def process() -> None:
                async with session.begin():
                    revisions = await acquire(session, strategy, first, second, first)
                    assert list(revisions) == ["11", "22"]
                    await finish(session, strategy, revisions, advance=advance)

            await TransactionRetry().run(process)

    await asyncio.gather(
        write("11", "22", advance=True), write("22", "11", advance=False)
    )

    async with migration_engine.connect() as connection:
        rows = await connection.exec_driver_sql(
            "SELECT applied_position, revision FROM directory_progress"
        )
        assert rows.all() == [(1, 2), (1, 2)]


@pytest.mark.parametrize("subscription", SUBSCRIPTIONS)
async def test_progress_guard_rolls_back_late_delivery(
    checkpoint_app: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    subscription: InboxSubscription,
) -> None:
    await prepare_progress(migration_engine)
    strategy = Guard.OPTIMISTIC
    pending = observation(member_observed, "11", 1, 1)
    deliveries = InboxDeliveryModel

    async with checkpoint_app() as worker, checkpoint_app() as writer:
        session = await worker.get(AsyncSession)
        other = await writer.get(AsyncSession)
        inbox = await worker.get(Inbox)
        quarantine = await writer.get(Quarantine)
        probe = GuildBarrierProbe(session=session)

        async with session.begin():
            await acquire(session, strategy, "11")
            await inbox.add(pending, subscription=InboxSubscription.COMMAND)

        attempts = 0

        async def process() -> None:
            nonlocal attempts
            attempts += 1
            async with session.begin():
                revisions = await acquire(session, strategy, "11")
                selected = await probe.claim("11", subscription)
                if attempts > 1:
                    assert selected is None
                    return

                assert selected == pending.event_id
                async with other.begin():
                    current = await acquire(other, strategy, "11")
                    await block(quarantine, 2, 1, "11")
                    await finish(other, strategy, current, advance=False)

                await session.execute(
                    update(deliveries)
                    .where(
                        deliveries.subscription == subscription,
                        deliveries.event_id == selected,
                    )
                    .values(status=MessageStatus.PROCESSED)
                )
                await finish(
                    session,
                    strategy,
                    revisions,
                    advance=subscription is InboxSubscription.COMMAND,
                )

        await TransactionRetry().run(process)
        assert attempts == 2

        async with session.begin():
            assert (
                await session.scalar(
                    select(deliveries.status).where(
                        deliveries.subscription == subscription
                    )
                )
                == MessageStatus.PENDING
            )
            assert (
                await session.execute(
                    text("SELECT applied_position, revision FROM directory_progress")
                )
            ).one() == (0, 1)
