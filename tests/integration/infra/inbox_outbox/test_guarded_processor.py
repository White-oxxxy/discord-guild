import asyncio
import sys
from dataclasses import replace
from time import perf_counter

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.barrier_guard import (
    Guard,
    StaleGuardError,
    finish,
    prepare_progress,
)
from tests.factories.guarded_processor import (
    DeliveryBlockedError,
    guarded_delivery,
    register_barrier,
)
from tests.factories.observations import member_update

pytestmark = pytest.mark.migrated_queue


async def test_progress_gap_and_retry(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    first = replace(member_observed, stream_position=1)
    second = replace(
        member_update(first), action="add", user_id="23", roles=first.roles
    )
    progress = text(
        "SELECT applied_position, revision FROM directory_progress WHERE guild_id = '11'"
    )

    async with session.begin():
        await inbox.add(second, subscription=InboxSubscription.COMMAND)

    assert await guarded_delivery(queue_request, processor) == MessageStatus.PROCESSED
    async with session.begin():
        assert (await session.execute(progress)).one() == (0, 1)
        await inbox.add(first, subscription=InboxSubscription.COMMAND)

    attempts = 0

    async def retry() -> None:
        nonlocal attempts
        attempts += 1
        assert (await session.execute(progress)).one() == (2, 2)
        if attempts == 1:
            await session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

    assert (
        await guarded_delivery(queue_request, processor, after_write=retry)
        == MessageStatus.PROCESSED
    )
    assert attempts == 2

    async with session.begin():
        assert (await session.execute(progress)).one() == (2, 2)
        assert (
            await session.scalar(
                text("SELECT count(*) FROM inbox_deliveries WHERE status='PROCESSED'")
            )
            == 2
        )
        assert await session.scalar(text("SELECT count(*) FROM domain_events")) > 0
        assert await session.scalar(text("SELECT count(*) FROM outbox")) > 0


async def test_stale_guard_and_blocked_subscriptions(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)

    async with session.begin():
        await inbox.add(
            replace(
                member_observed,
                stream_position=1,
                joined_at=member_observed.observed_at,
            ),
            subscription=InboxSubscription.COMMAND,
        )

    async def stale() -> None:
        await finish(session, Guard.LOCK, {"11": 0}, advance=False)

    with pytest.raises(StaleGuardError):
        await guarded_delivery(queue_request, processor, after_write=stale)

    await register_barrier(queue_request)

    assert processor.selector.blocked is not None
    assert processor.selector.blocked.queue_key == "11"
    assert await guarded_delivery(queue_request, processor) is None
    assert processor.selector.blocked is None

    for target in (processor, evidence):
        with pytest.raises(DeliveryBlockedError):
            for _ in range(5):
                assert await guarded_delivery(queue_request, target) is None
                row = InboxDeliveryModel
                pending = select(row.id).where(
                    row.event_id == member_observed.event_id,
                    row.subscription == target.subscription,
                    row.status == MessageStatus.PENDING,
                    row.next_attempt_at.is_(None),
                )

                async with session.begin():
                    assert await session.scalar(pending) is not None

                await asyncio.sleep(0.01)

    async with session.begin():
        assert (
            await session.scalar(
                text("SELECT count(*) FROM inbox_deliveries WHERE status='PENDING'")
            )
            == 2
        )
        assert await session.scalar(text("SELECT count(*) FROM domain_events")) == 0
        assert await session.scalar(text("SELECT count(*) FROM outbox")) == 0
        assert (
            await session.execute(
                text("SELECT applied_position, revision FROM directory_progress")
            )
        ).one() == (0, 1)


async def test_concurrent_registration(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    await prepare_progress(migration_engine)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)

    async with session.begin():
        await session.execute(
            text(
                "INSERT INTO directory_progress (guild_id, applied_position) VALUES ('11',0)"
            )
        )
        await inbox.add(
            replace(member_observed, stream_position=1),
            subscription=InboxSubscription.COMMAND,
        )

    writer = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "tests.factories.barrier_writer",
        str(migration_engine.url),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    reader, sender = writer.stdout, writer.stdin
    assert reader is not None and sender is not None
    acquired: list[float] = []
    before_signal: list[float] = []

    async def race() -> None:
        if before_signal:
            return

        before_signal.append(perf_counter())
        sender.write(b"check\n")
        await sender.drain()
        assert await reader.readline() == b"locked\n"

    try:
        async with asyncio.timeout(60):
            assert await reader.readline() == b"ready\n"
            status = await guarded_delivery(
                queue_request, processor, after_write=race, acquired=acquired
            )
            completed = perf_counter()
            assert status == MessageStatus.PROCESSED
            report = (await reader.readline()).decode().split()
            assert await writer.wait() == 0
            assert report[0] == "registered"
    finally:
        if writer.returncode is None:
            writer.kill()
            await writer.wait()

    async with session.begin():
        assert (
            await session.execute(
                text("SELECT applied_position, revision FROM directory_progress")
            )
        ).one() == (1, 2)
        assert (
            await session.scalar(text("SELECT count(*) FROM inbox_processing_barriers"))
            == 1
        )
        assert await session.scalar(text("SELECT count(*) FROM domain_events")) > 0
        assert await session.scalar(text("SELECT count(*) FROM outbox")) > 0
        assert (
            await session.scalar(
                text("SELECT count(*) FROM inbox_deliveries WHERE status='PROCESSED'")
            )
            == 1
        )

    print(
        f"\nphase=guarded attempts={len(acquired)} handler_ms={(before_signal[0] - acquired[0]) * 1000:.3f} "
        f"through_commit_ms={(completed - acquired[0]) * 1000:.3f} registration_ms={float(report[1]):.3f}",
        flush=True,
    )
