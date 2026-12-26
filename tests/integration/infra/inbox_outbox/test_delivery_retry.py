import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from prometheus_client import CollectorRegistry
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.config import Config
from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.candidate_reader import (
    CANDIDATE_BATCH_SIZE,
    InboxCandidateReader,
    InboxPageReader,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.resilient import (
    InboxCircuitBreaker,
    ResilientInboxProcessor,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.metrics.inbox import create_inbox_metrics
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.backlog import seed_delayed_inbox
from tests.factories.observations import member_update
from tests.fixtures.metrics import read_metrics
from tests.ioc.database import engine_provider, inbox_settings

COMMAND = InboxSubscription.COMMAND
DEFERRALS = "discord_guild_inbox_deferrals_total"


@pytest.mark.parametrize("decode", [False, True])
async def test_failed_head_blocks_only_its_partition(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    decode: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    manager = await queue_request.get(TransactionalManager)
    first = replace(member_observed, joined_at=member_observed.observed_at)
    second = member_update(first)
    other = replace(member_update(second), guild_id="99")

    async with session.begin():
        for event in (first, second, other):
            await inbox.add(event, subscription=COMMAND)

    async def fail(event: BaseIntegrationEvent) -> None:
        assert event == first
        raise RuntimeError

    processor = InboxProcessor(
        inbox,
        manager,
        fail,
        await queue_request.get(InboxPageReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=COMMAND,
    )

    registry = CollectorRegistry()
    processor.selector.buffer.metrics = create_inbox_metrics(registry)[COMMAND]

    if decode:
        with patch.object(InboxEventMapper, "to_event", side_effect=ValueError):
            assert (
                await processor.process_with_recovery(delay_ms=60000)
                is DeferralOutcome.SAVED
            )
    else:
        assert (
            await processor.process_with_recovery(delay_ms=60000)
            is DeferralOutcome.SAVED
        )

    assert (
        registry.get_sample_value(
            DEFERRALS,
            {
                "subscription": "command",
                "reason": "processing_error",
                "outcome": "saved",
            },
        )
        == 1
    )

    row = InboxDeliveryModel
    head = select(row).where(
        row.subscription == COMMAND, row.event_id == first.event_id
    )

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        reader = await request.get(Inbox)
        db = await request.get(AsyncSession)

        async with db.begin():
            pending = await db.scalar(head)
            assert pending is not None
            assert pending.status is MessageStatus.PENDING
            assert pending.failure_count == 1
            assert pending.next_attempt_at is not None
            assert pending.last_error_code == (
                "ValueError" if decode else "RuntimeError"
            )
            assert pending.retry_key is None
            assert (
                await reader.get_next_pending(subscription=InboxSubscription.EVIDENCE)
                == first
            )
            await reader.mark_as_processed(
                first.event_id, subscription=InboxSubscription.EVIDENCE
            )
            assert await reader.get_next_pending(subscription=COMMAND) == other
            await reader.mark_as_processed(other.event_id, subscription=COMMAND)
            assert await reader.get_next_pending(subscription=COMMAND) is None
            assert await reader.to_processed(subscription=COMMAND) == []

        async with db.begin():
            await db.execute(
                update(row)
                .where(row.subscription == COMMAND, row.event_id == first.event_id)
                .values(next_attempt_at=func.now())
            )

        async with db.begin():
            assert await reader.get_next_pending(subscription=COMMAND) == first
            await reader.mark_as_processed(first.event_id, subscription=COMMAND)
            assert await reader.get_next_pending(subscription=COMMAND) == second
            await reader.mark_as_processed(second.event_id, subscription=COMMAND)

    async with session.begin():
        session.expire_all()
        saved = await session.scalar(head)
        assert saved is not None
        assert saved.status is MessageStatus.PROCESSED
        assert saved.next_attempt_at is saved.last_error_code is None
        assert (
            await inbox.defer_selected(delay_ms=60000, error_code="stale")
            is DeferralOutcome.STALE
        )


@pytest.mark.parametrize("error", [ConnectionError(), PoolTimeoutError()])
async def test_database_outage_does_not_defer_individual_message(
    error: Exception,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    manager = await queue_request.get(TransactionalManager)

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)

    async def offline(_event: BaseIntegrationEvent) -> None:
        raise error

    processor = InboxProcessor(
        inbox,
        manager,
        offline,
        await queue_request.get(InboxPageReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=COMMAND,
    )

    with pytest.raises(type(error)):
        await processor.process_with_recovery(delay_ms=60000)

    async with session.begin():
        assert await session.scalar(select(InboxDeliveryModel.failure_count)) == 0
        assert await inbox.get_next_pending(subscription=COMMAND) == member_observed


@pytest.mark.parametrize("processed", [True, False])
async def test_stale_failure_cannot_overwrite_another_worker(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    processed: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)

    async with session.begin() as attempt:
        assert await inbox.get_next_pending(subscription=COMMAND) == member_observed
        await attempt.rollback()

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        other = await request.get(Inbox)
        db = await request.get(AsyncSession)

        async with db.begin() as concurrent:
            assert await other.get_next_pending(subscription=COMMAND) == member_observed

            if processed:
                await other.mark_as_processed(
                    member_observed.event_id, subscription=COMMAND
                )
            else:
                await concurrent.rollback()

        if not processed:
            async with db.begin():
                assert (
                    await other.defer_selected(delay_ms=60000, error_code="current")
                    is DeferralOutcome.SAVED
                )

    async with session.begin():
        assert (
            await inbox.defer_selected(
                delay_ms=1000, error_code="query_timeout", count_failure=False
            )
            is DeferralOutcome.STALE
        )
        assert (
            await inbox.defer_selected(delay_ms=1000, error_code="stale")
            is DeferralOutcome.STALE
        )
        row = (await session.scalars(select(InboxDeliveryModel))).one()

        if processed:
            assert row.status == MessageStatus.PROCESSED
            assert row.failure_count == 0
            assert row.next_attempt_at is row.last_error_code is None
        else:
            assert row.status == MessageStatus.PENDING
            assert row.failure_count == 1
            assert row.last_error_code == "current"


@pytest.mark.parametrize("same_time", [False, True])
async def test_delay_blocks_only_following_deliveries(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    same_time: bool,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    row = InboxDeliveryModel
    blocked = replace(member_observed, guild_id="99")
    first = member_update(member_observed)
    delayed = member_update(first)
    last = member_update(delayed)

    if same_time:
        delayed = replace(delayed, accurate_at=first.accurate_at)
        last = replace(last, accurate_at=first.accurate_at)

    async with session.begin():
        await inbox.add(blocked, subscription=COMMAND)

        if same_time:
            await inbox.add(first, subscription=COMMAND)

        await inbox.add(delayed, subscription=COMMAND)
        await inbox.add(last, subscription=COMMAND)
        await session.execute(
            update(row)
            .where(
                row.subscription == COMMAND,
                row.event_id.in_((blocked.event_id, delayed.event_id)),
            )
            .values(next_attempt_at=func.now() + timedelta(hours=1))
        )

    async with session.begin():
        if not same_time:
            await inbox.add(first, subscription=COMMAND)

        assert await inbox.get_next_pending(subscription=COMMAND) == first
        await inbox.mark_as_processed(first.event_id, subscription=COMMAND)
        assert await inbox.get_next_pending(subscription=COMMAND) is None


@pytest.mark.parametrize("change", ["earlier", "deferred", "finished", "requeued"])
async def test_claim_rechecks_partition_head(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    change: str,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    reader = await queue_request.get(InboxCandidateReader)
    first = member_observed
    second = member_update(first)
    last = member_update(second)

    async with session.begin():
        if change == "requeued":
            await inbox.add(first, subscription=COMMAND)
            assert await inbox.get_next_pending(subscription=COMMAND) == first
            await inbox.mark_as_failed(first.event_id, subscription=COMMAND)

        await inbox.add(second, subscription=COMMAND)
        await inbox.add(last, subscription=COMMAND)

    async with session.begin():
        (candidate,) = await reader.find_batch(subscription=COMMAND)

    async with session.begin():
        if change == "earlier":
            await inbox.add(first, subscription=COMMAND)
        elif change == "requeued":
            assert await inbox.requeue_failed(first.event_id, subscription=COMMAND)
        elif change == "deferred":
            row = InboxDeliveryModel
            await session.execute(
                update(row)
                .where(row.subscription == COMMAND, row.event_id == second.event_id)
                .values(next_attempt_at=func.now() + timedelta(hours=1))
            )
        else:
            assert await inbox.claim(candidate) == second
            await inbox.mark_as_processed(second.event_id, subscription=COMMAND)

    async with session.begin():
        claimed = await inbox.claim(candidate)

        if change == "deferred":
            assert claimed is None
        elif change == "finished":
            assert claimed == last
        else:
            assert claimed == first


async def test_processor_skips_locked_partition_without_overtaking(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    reader = await queue_request.get(InboxCandidateReader)
    following = member_update(member_observed)
    independent = replace(member_update(following), guild_id="99")

    async with session.begin():
        for item in (member_observed, following, independent):
            await inbox.add(item, subscription=COMMAND)

    async with session.begin():
        batch = await reader.find_batch(subscription=COMMAND)
        candidate = batch[0]

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
        asyncio.timeout(10),
        session.begin(),
    ):
        other = await request.get(Inbox)
        other_session = await request.get(AsyncSession)
        processor = await request.get(InboxProcessor)
        handled: list[BaseIntegrationEvent] = []

        async def handle(event: BaseIntegrationEvent) -> None:
            handled.append(event)

        processor = replace(processor, _handle=handle)
        assert await inbox.claim(candidate) == member_observed

        async with other_session.begin():
            assert await other.claim(candidate) is None

        assert await processor.process_next() == MessageStatus.PROCESSED
        assert handled == [independent]
        assert await processor.process_next() is None
        await inbox.mark_as_processed(member_observed.event_id, subscription=COMMAND)

    async with session.begin():
        assert await inbox.claim(candidate) == following


async def test_concurrent_append_during_expanded_claim(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    blocked = replace(member_observed, guild_id="99")
    first = member_update(member_observed)
    following = member_update(first)
    row = InboxDeliveryModel

    async with session.begin():
        await inbox.add(blocked, subscription=COMMAND)
        await inbox.add(first, subscription=COMMAND)
        await session.execute(
            update(row)
            .where(row.subscription == COMMAND, row.event_id == blocked.event_id)
            .values(next_attempt_at=func.now() + timedelta(hours=1))
        )

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
        asyncio.timeout(10),
    ):
        writer = await request.get(Inbox)
        other_session = await request.get(AsyncSession)
        handled: list[BaseIntegrationEvent] = []

        async def handle(event: BaseIntegrationEvent) -> None:
            handled.append(event)

            if len(handled) == 1:
                async with other_session.begin():
                    await writer.add(following, subscription=COMMAND)

        processor = replace(processor, _handle=handle)
        assert await processor.process_next() == MessageStatus.PROCESSED
        assert await processor.process_next() == MessageStatus.PROCESSED
        assert await processor.process_next() is None
        assert handled == [first, following]


async def test_candidate_batches_preserve_head_order_and_subscription(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    reader = await queue_request.get(InboxCandidateReader)
    item = member_observed
    guilds = [str(9000 - i) for i in range(CANDIDATE_BATCH_SIZE + 2)]

    async with session.begin():
        for guild in guilds:
            for _ in range(2):
                item = replace(
                    member_update(item),
                    guild_id=guild,
                    accurate_at=member_observed.accurate_at,
                    joined_at=member_observed.observed_at,
                )
                await inbox.add(item, subscription=COMMAND)

        row = InboxDeliveryModel
        await session.execute(
            update(row)
            .where(row.subscription == COMMAND, row.queue_key == guilds[0])
            .values(next_attempt_at=func.now() + timedelta(hours=1))
        )

    async with session.begin():
        first = await reader.find_batch(subscription=COMMAND)
        second = await reader.find_batch(subscription=COMMAND, excluded=first)
        evidence = await reader.find_batch(
            subscription=InboxSubscription.EVIDENCE,
            excluded=first,
        )

        assert [item.queue_key for item in first] == guilds[1:-1]
        assert [item.queue_key for item in second] == guilds[-1:]
        assert [item.queue_key for item in evidence] == guilds[:CANDIDATE_BATCH_SIZE]
        assert not await reader.find_batch(
            subscription=COMMAND, excluded=first + second
        )


async def test_tied_heads_resume_after_slow_commits_and_late_insert(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    now = 0.0
    processor.selector.buffer.clock = lambda: now
    row = InboxDeliveryModel
    item = member_observed
    expected = []
    handled = []

    async with session.begin():
        await inbox.add(item, subscription=COMMAND)
        await session.execute(
            update(row)
            .where(row.subscription == COMMAND)
            .values(next_attempt_at=func.now() + timedelta(days=1))
        )

        for i in range(35):
            item = replace(
                member_update(item),
                guild_id=str(90000 + i),
                accurate_at=member_observed.accurate_at + timedelta(seconds=2),
            )
            expected.append(item.event_id)
            await inbox.add(item, subscription=COMMAND)

    async def handle(message: BaseIntegrationEvent) -> None:
        nonlocal now
        handled.append(message.event_id)
        now += 1.1

    processor = replace(processor, _handle=handle)
    assert await processor.process_next() == MessageStatus.PROCESSED
    late = replace(
        member_update(item),
        guild_id="99",
        accurate_at=member_observed.accurate_at + timedelta(seconds=1),
    )

    async with session.begin():
        await inbox.add(late, subscription=COMMAND)

    for _ in range(35):
        assert await processor.process_next() == MessageStatus.PROCESSED

    assert handled == [*expected, late.event_id]
    assert await processor.process_next() is None


async def test_selector_metrics_cover_expiration_retry_and_shutdown(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    unused_tcp_port: int,
) -> None:
    await seed_delayed_inbox(migration_engine, 1)
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    settings = replace(
        inbox_settings(), metrics_enabled=True, metrics_port=unused_tcp_port
    )
    config = Config(inbox=settings)
    now = 0.0
    attempts = 0

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)
        await inbox.add(member_update(member_observed), subscription=COMMAND)

    async def handle(message: BaseIntegrationEvent) -> None:
        nonlocal attempts
        attempts += 1

        if attempts == 1:
            await session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

    async with create_container(config=config) as app:
        selectors = await app.get(InboxSelectors)
        selectors.command.buffer.clock = lambda: now
        processor = replace(
            await queue_request.get(InboxProcessor),
            selector=selectors.command,
            _handle=handle,
        )
        handler = ResilientInboxProcessor(
            _processor=processor, _breaker=await app.get(InboxCircuitBreaker)
        )

        assert await handler.process_next(delay_ms=2000) == MessageStatus.PROCESSED
        now += 1.1
        assert await handler.process_next(delay_ms=2000) == MessageStatus.PROCESSED
        assert await handler.process_next(delay_ms=2000) is None

        report = await asyncio.to_thread(read_metrics, unused_tcp_port)

        assert (
            'discord_guild_inbox_polls_total{outcome="processed",subscription="command"} 2.0'
            in report
        )
        assert (
            'discord_guild_inbox_polls_total{outcome="empty",subscription="command"} 1.0'
            in report
        )
        assert (
            'discord_guild_inbox_deferral_seconds_count{subscription="command"} 0.0'
            in report
        )

        assert (
            'discord_guild_circuit_breaker_state{dependency="cockroachdb",state="closed"} 1.0'
            in report
        )
        assert (
            'discord_guild_circuit_breaker_probes_total{dependency="cockroachdb"} 0.0'
            in report
        )
        assert (
            'discord_guild_circuit_breaker_openings_total{dependency="cockroachdb"} 0.0'
            in report
        )

        for name, value in (
            ("processing_seconds_count", 3),
            ("candidate_hits_total", 2),
            ("candidate_misses_total", 1),
            ("candidate_expired_total", 1),
            ("candidate_depth", 0),
            ("candidate_search_seconds_count", 4),
            ("serialization_conflicts_total", 1),
        ):
            assert (
                f'discord_guild_inbox_{name}{{subscription="command"}} {value}.0'
                in report
            )
            assert (
                f'discord_guild_inbox_{name}{{subscription="evidence"}} 0.0' in report
            )

    with pytest.raises(OSError):
        await asyncio.to_thread(read_metrics, unused_tcp_port)


async def test_fast_claims_yield_to_other_groups(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    selector = processor.selector
    limit = selector.buffer.settings.max_consecutive_claims
    other = replace(member_update(member_observed), guild_id="99")
    handled = []

    async def handle(message: BaseIntegrationEvent) -> None:
        handled.append(message.event_id)

    processor = replace(processor, _handle=handle)

    async with session.begin():
        await inbox.add(other, subscription=COMMAND)

    for i in range(limit + 2):
        timestamp = member_observed.observed_at - timedelta(seconds=i)
        late = replace(
            member_update(member_observed), accurate_at=timestamp, observed_at=timestamp
        )

        async with session.begin():
            await inbox.add(late, subscription=COMMAND)

        assert await processor.process_next() == MessageStatus.PROCESSED

    assert handled[-1] == other.event_id
    assert await processor.process_next() == MessageStatus.PROCESSED
    assert await processor.process_next() is None
    assert selector.processed == 0


@pytest.mark.parametrize("expire", [False, True])
async def test_query_timeouts_do_not_starve_other_partitions(
    expire: bool,
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    selector = (await queue_request.get(InboxSelectors)).command
    now = 0.0
    selector.buffer.clock = lambda: now
    first = member_observed
    follower = member_update(first)
    second = replace(member_update(follower), guild_id="98")
    healthy = replace(member_update(second), guild_id="99")

    async with session.begin():
        for event in (first, follower, second, healthy):
            await inbox.add(event, subscription=COMMAND)

    attempts: list[BaseIntegrationEvent] = []
    stalled = True

    async def handle(event: BaseIntegrationEvent) -> None:
        nonlocal now
        attempts.append(event)

        if stalled and event in (first, second):
            if expire:
                now += 60

            async with asyncio.timeout(0.1):
                await session.execute(text("SELECT pg_sleep(2)"))

    processor = InboxProcessor(
        inbox,
        await queue_request.get(TransactionalManager),
        handle,
        await queue_request.get(InboxPageReader),
        selector=selector,
        subscription=COMMAND,
    )

    registry = CollectorRegistry()
    selector.buffer.metrics = create_inbox_metrics(registry)[COMMAND]

    with patch.object(inbox, "defer_selected", side_effect=ConnectionError):
        for expected in (first, second):
            with pytest.raises(ConnectionError):
                await processor.process_with_recovery(delay_ms=2000)

            assert attempts[-1] == expected

    assert (
        registry.get_sample_value(
            DEFERRALS,
            {"subscription": "command", "reason": "query_timeout", "outcome": "error"},
        )
        == 2
    )
    assert (
        registry.get_sample_value(
            "discord_guild_inbox_timeout_deferrals_unsaved_total",
            {"subscription": "command"},
        )
        == 2
    )

    assert (
        await processor.process_with_recovery(delay_ms=2000) == MessageStatus.PROCESSED
    )
    assert attempts == [first, second, healthy]

    async with session.begin():
        rows = (
            await session.scalars(
                select(InboxDeliveryModel).where(
                    InboxDeliveryModel.subscription == COMMAND
                )
            )
        ).all()
        assert {
            row.event_id for row in rows if row.status == MessageStatus.PENDING
        } == {first.event_id, follower.event_id, second.event_id}
        assert all(
            row.failure_count == 0 and row.next_attempt_at is None for row in rows
        )

    stalled = False

    for _ in range(3):
        assert (
            await processor.process_with_recovery(delay_ms=2000)
            == MessageStatus.PROCESSED
        )

    assert attempts[3:] == [first, follower, second]
    assert await processor.process_next() is None


async def test_timeout_deferral_survives_restart_and_serialization_retry(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    registry = CollectorRegistry()
    buffer = processor.selector.buffer
    buffer.metrics = create_inbox_metrics(registry)[COMMAND]
    buffer.settings = replace(buffer.settings, query_timeout_delay_ms=45000)
    follower = member_update(member_observed)
    healthy = replace(member_update(follower), guild_id="99")
    row = InboxDeliveryModel
    head = (row.event_id == member_observed.event_id) & (row.subscription == COMMAND)

    async with session.begin():
        for event in (member_observed, follower, healthy):
            await inbox.add(event, subscription=COMMAND)

        await session.execute(update(row).where(head).values(failure_count=3))

    async def stalled(event: BaseIntegrationEvent) -> None:
        assert event == member_observed

        async with asyncio.timeout(0.1):
            await session.execute(text("SELECT pg_sleep(2)"))

    save = inbox.defer_selected
    attempts = 0

    async def conflicting_save(
        *, delay_ms: int, error_code: str, count_failure: bool
    ) -> DeferralOutcome:
        nonlocal attempts
        attempts += 1
        saved = await save(
            delay_ms=delay_ms, error_code=error_code, count_failure=count_failure
        )

        if attempts == 1:
            await session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

        return saved

    with patch.object(inbox, "defer_selected", conflicting_save):
        processor = replace(processor, _handle=stalled)
        assert (
            await processor.process_with_recovery(delay_ms=2000)
            is DeferralOutcome.SAVED
        )

    assert attempts == 2
    assert (
        registry.get_sample_value(
            "discord_guild_inbox_deferral_seconds_count", {"subscription": "command"}
        )
        == 1
    )
    assert (
        registry.get_sample_value(
            DEFERRALS,
            {"subscription": "command", "reason": "query_timeout", "outcome": "saved"},
        )
        == 1
    )
    assert (
        registry.get_sample_value(
            "discord_guild_inbox_timeout_deferrals_saved_total",
            {"subscription": "command"},
        )
        == 1
    )
    assert (
        registry.get_sample_value(
            "discord_guild_inbox_timeout_deferrals_unsaved_total",
            {"subscription": "command"},
        )
        == 0
    )

    async with session.begin():
        assert (
            await inbox.defer_selected(
                delay_ms=10, error_code="stale", count_failure=False
            )
            is DeferralOutcome.STALE
        )

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        db = await request.get(AsyncSession)
        other = await request.get(Inbox)

        async with db.begin():
            pending = await db.scalar(select(row).where(head))
            assert pending is not None
            assert pending.status is MessageStatus.PENDING
            assert pending.failure_count == 3
            assert pending.last_error_code == "query_timeout"
            assert pending.next_attempt_at is not None
            delay = await db.scalar(
                select(row.next_attempt_at - row.updated_at).where(head)
            )
            assert delay == timedelta(seconds=45)
            assert await other.get_next_pending(subscription=COMMAND) == healthy
            await other.mark_as_processed(healthy.event_id, subscription=COMMAND)
            assert await other.get_next_pending(subscription=COMMAND) is None

        async with db.begin():
            await db.execute(update(row).where(head).values(next_attempt_at=func.now()))

        async with db.begin():
            assert await other.get_next_pending(subscription=COMMAND) == member_observed
            await other.mark_as_processed(
                member_observed.event_id, subscription=COMMAND
            )
            assert await other.get_next_pending(subscription=COMMAND) == follower


async def test_timeout_before_claim_cannot_defer_previous_selection(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)

    async with session.begin():
        await inbox.add(member_observed, subscription=COMMAND)

    async with session.begin() as attempt:
        assert await inbox.get_next_pending(subscription=COMMAND) == member_observed
        await attempt.rollback()

    with (
        patch.object(inbox, "try_first", side_effect=TimeoutError),
        patch.object(inbox, "defer_selected") as save,
        pytest.raises(TimeoutError),
    ):
        await processor.process_with_recovery(delay_ms=2000)

    save.assert_not_awaited()

    async with session.begin():
        assert await inbox.get_next_pending(subscription=COMMAND) == member_observed


async def test_reservation_survives_timeout_until_deferral_is_saved(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    follower = member_update(member_observed)
    other = replace(member_update(follower), guild_id="99")
    row = InboxDeliveryModel
    head = (row.event_id == member_observed.event_id) & (row.subscription == COMMAND)

    async with session.begin():
        for event in (member_observed, follower, other):
            await inbox.add(event, subscription=COMMAND)

    async with session.begin():
        assert await inbox.get_next_pending(subscription=COMMAND) == member_observed
        version = await session.scalar(
            update(row)
            .where(head, row.status == MessageStatus.PROCESSING)
            .values(
                status=MessageStatus.PENDING,
                next_attempt_at=func.statement_timestamp() + timedelta(seconds=30),
            )
            .returning(row.updated_at)
        )

    assert version is not None
    resume = (
        update(row)
        .where(
            head,
            row.status == MessageStatus.PENDING,
            row.updated_at == version,
            row.next_attempt_at > func.statement_timestamp(),
        )
        .values(status=MessageStatus.PROCESSING)
        .returning(row.id)
    )

    with pytest.raises(TimeoutError):
        async with session.begin():
            assert await session.scalar(resume) is not None

            async with session.begin_nested(), asyncio.timeout(0.1):
                await session.execute(text("SELECT pg_sleep(2)"))

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        replica = await request.get(Inbox)
        db = await request.get(AsyncSession)

        async with db.begin():
            assert await replica.get_next_pending(subscription=COMMAND) == other
            await replica.mark_as_processed(other.event_id, subscription=COMMAND)
            assert await replica.get_next_pending(subscription=COMMAND) is None

        async with session.begin():
            assert (
                await session.scalar(
                    update(row)
                    .where(
                        head,
                        row.status == MessageStatus.PENDING,
                        row.updated_at == version,
                    )
                    .values(
                        next_attempt_at=func.statement_timestamp()
                        + timedelta(seconds=10),
                        last_error_code="query_timeout",
                    )
                    .returning(row.id)
                )
                is not None
            )

        async with session.begin():
            assert await session.scalar(resume) is None

        async with db.begin():
            assert await replica.get_next_pending(subscription=COMMAND) is None
            await db.execute(update(row).where(head).values(next_attempt_at=func.now()))

        async with db.begin():
            assert (
                await replica.get_next_pending(subscription=COMMAND) == member_observed
            )
            await replica.mark_as_processed(
                member_observed.event_id, subscription=COMMAND
            )
            assert await replica.get_next_pending(subscription=COMMAND) == follower


@pytest.mark.parametrize("kind", [InboxProcessor, EvidenceInboxProcessor])
async def test_timeout_deferral_is_stale_after_another_worker_commits(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    kind: type[InboxProcessor],
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(kind)
    subscription = processor.subscription
    registry = CollectorRegistry()
    processor.selector.buffer.metrics = create_inbox_metrics(registry)[subscription]
    item = replace(member_observed, joined_at=member_observed.observed_at)

    async with session.begin():
        await inbox.add(item, subscription=COMMAND)

    async def stalled(event: BaseIntegrationEvent) -> None:
        await processor._handle(event)

        async with asyncio.timeout(0.1):
            await session.execute(text("SELECT pg_sleep(2)"))

    first = replace(processor, _handle=stalled)
    save = inbox.defer_selected

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        second = await request.get(kind)

        async def delayed_save(
            *, delay_ms: int, error_code: str, count_failure: bool
        ) -> DeferralOutcome:
            assert await second.process_next() == MessageStatus.PROCESSED

            return await save(
                delay_ms=delay_ms, error_code=error_code, count_failure=count_failure
            )

        with patch.object(inbox, "defer_selected", delayed_save):
            assert (
                await first.process_with_recovery(delay_ms=2000)
                is DeferralOutcome.STALE
            )

        assert first.selector.blocked is None
        assert first.selector.first() is None
        assert first.selector.cursor is None
        assert await first.process_next() is None

    labels = {"subscription": subscription.value, "reason": "query_timeout"}

    for outcome, count in (("saved", 0), ("stale", 1), ("error", 0)):
        assert (
            registry.get_sample_value(DEFERRALS, {**labels, "outcome": outcome})
            == count
        )

    row = InboxDeliveryModel

    async with session.begin():
        delivery = await session.scalar(
            select(row).where(
                row.subscription == subscription, row.event_id == item.event_id
            )
        )
        assert delivery is not None
        assert delivery.status == MessageStatus.PROCESSED
        assert delivery.next_attempt_at is None
        assert delivery.failure_count == 0


@pytest.mark.parametrize("buffered", [False, True])
@pytest.mark.parametrize("error", [RuntimeError, TimeoutError])
async def test_skipped_deferral_continues_with_another_group(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    buffered: bool,
    error: type[Exception],
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    first = member_observed
    follower = member_update(first)
    healthy = replace(member_update(follower), guild_id="99")

    async with session.begin():
        for item in (first, follower, healthy):
            await inbox.add(item, subscription=COMMAND)

    attempts: list[BaseIntegrationEvent] = []

    async def handle(event: BaseIntegrationEvent) -> None:
        attempts.append(event)

        if len(attempts) == 1:
            raise error

    if buffered:
        processor.selector.processed = (
            processor.selector.buffer.settings.max_consecutive_claims
        )

    worker = replace(processor, _handle=handle)

    with patch.object(inbox, "defer_selected", return_value=DeferralOutcome.SKIPPED):
        assert (
            await worker.process_with_recovery(delay_ms=2000) is DeferralOutcome.SKIPPED
        )

    assert await worker.process_next() is MessageStatus.PROCESSED
    assert attempts == [first, healthy]

    for _ in range(2):
        assert await worker.process_next() is MessageStatus.PROCESSED

    assert attempts == [first, healthy, first, follower]
