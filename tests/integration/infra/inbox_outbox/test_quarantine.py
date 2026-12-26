import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.adapters.quarantine import (
    SQLAlchemyQuarantineAdapter,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineTransitionException,
    QuarantineAdmissionException,
    QuarantineConflictException,
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    ProcessingBarrier,
    QuarantineEntry,
    QuarantineStatus,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import kafka_record

BARRIERS = (
    ProcessingBarrier(
        scope=BarrierScope.GUILD, guild_id="1", first_blocked_position=101
    ),
    ProcessingBarrier(scope=BarrierScope.GUILD, guild_id="2"),
)


async def test_duplicate_preserves_admission_and_remaining_barrier(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    record = kafka_record()
    inbox = await queue_request.get(Inbox)
    event_id = member_observed.event_id

    async with session.begin():
        entry = await quarantine.register(
            record,
            error_code="schema",
            barriers=BARRIERS,
            next_attempt_at=datetime.now(UTC),
        )
        assert entry.status is QuarantineStatus.WAITING
        assert await quarantine.get(entry.id) == entry

    async with session.begin():
        await inbox.add(member_observed, subscription=InboxSubscription.COMMAND)
        await quarantine.admit(entry, event=member_observed)
        assert set(
            await session.scalars(select(InboxProcessingBarrierModel.scope_key))
        ) == {"1", "2"}

        await session.execute(
            delete(InboxProcessingBarrierModel).where(
                InboxProcessingBarrierModel.scope_key == "1"
            )
        )

    async with session.begin():
        duplicate = await quarantine.register(
            record, error_code="other", barriers=BARRIERS
        )
        assert duplicate == replace(
            entry,
            status=QuarantineStatus.ADMITTED,
            admitted_event_id=event_id,
            attempts=1,
            version=1,
            next_attempt_at=None,
        )
        assert (
            await session.scalars(select(InboxProcessingBarrierModel.scope_key))
        ).all() == ["2"]


@pytest.mark.parametrize(
    "changes", [{"topic": "other"}, {"key": b""}, {"headers": b""}, {"payload": None}]
)
async def test_conflicting_record_does_not_replace_original(
    queue_request: AsyncContainer, changes: dict[str, object]
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    record = kafka_record()

    async with session.begin():
        entry = await quarantine.register(
            record, error_code="invalid", barriers=BARRIERS
        )

    with pytest.raises(QuarantineConflictException):
        async with session.begin():
            await quarantine.register(
                replace(record, **changes), error_code="invalid", barriers=BARRIERS
            )

    async with session.begin():
        assert await quarantine.get(entry.id) == entry


async def test_registration_uses_callers_transaction(
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)

    entry = await quarantine.register(
        kafka_record(), error_code="invalid", barriers=BARRIERS
    )
    await session.rollback()

    async with session.begin():
        assert await quarantine.get(entry.id) is None
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None


async def test_concurrent_rejections_share_one_decision(
    event_models: DomainEventModelMapper,
    queue_request: AsyncContainer,
) -> None:
    factory = await queue_request.get(async_sessionmaker[WriteSession])
    retry = await queue_request.get(TransactionRetry)
    record = kafka_record()

    mapper = await queue_request.get(InboxEventMapper)

    async def register(code: str, barrier: ProcessingBarrier) -> QuarantineEntry:
        async with factory.begin() as session:
            return await SQLAlchemyQuarantineAdapter(
                session, mapper, event_models
            ).register(record, error_code=code, barriers=(barrier,))

    first, second = await asyncio.gather(
        retry.run(lambda: register("1", BARRIERS[0])),
        retry.run(lambda: register("2", BARRIERS[1])),
    )
    assert first == second
    assert first.status is QuarantineStatus.MANUAL

    async with factory.begin() as session:
        assert (await session.scalars(select(KafkaQuarantineModel.id))).all() == [
            first.id
        ]
        assert (
            await session.scalars(select(InboxProcessingBarrierModel.scope_key))
        ).all() == [first.error_code]


async def test_serialization_retry_recreates_registration_and_barriers(
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    retry = await queue_request.get(TransactionRetry)
    attempts: list[QuarantineEntry] = []

    async def register() -> QuarantineEntry:
        async with session.begin():
            entry = await quarantine.register(
                kafka_record(), error_code="invalid", barriers=BARRIERS
            )
            attempts.append(entry)

            if len(attempts) == 1:
                await session.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )

            return entry

    saved = await retry.run(register)
    assert len(attempts) == 2
    assert saved.id != attempts[0].id

    async with session.begin():
        assert await quarantine.get(attempts[0].id) is None
        assert await quarantine.get(saved.id) == saved

        reasons = await session.scalars(
            select(InboxProcessingBarrierModel.quarantine_id)
        )
        assert reasons.all() == [saved.id, saved.id]


@pytest.mark.parametrize(("delay", "absolute"), [(-1, False), (0, False), (1, True)])
async def test_retry_rejects_nonpositive_or_ambiguous_delay(
    queue_request: AsyncContainer, delay: int, absolute: bool
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    due = datetime.now(UTC)

    async with session.begin():
        entry = await quarantine.register(
            kafka_record(), error_code="schema", barriers=BARRIERS, next_attempt_at=due
        )

        with pytest.raises(InvalidQuarantineTransitionException):
            await quarantine.retry_failed(
                entry,
                next_attempt_at=due if absolute else None,
                retry_after=timedelta(seconds=delay),
            )

        assert await quarantine.get(entry.id) == entry


async def test_resume_and_failed_retries_preserve_original_reason(
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    due = datetime.now(UTC)

    async with session.begin():
        entry = await quarantine.register(
            kafka_record(), error_code="schema", barriers=BARRIERS
        )
        await quarantine.resume(entry, next_attempt_at=due)
        waiting = replace(
            entry, version=1, status=QuarantineStatus.WAITING, next_attempt_at=due
        )
        assert await quarantine.get(entry.id) == waiting

        await quarantine.retry_failed(waiting, next_attempt_at=due)
        retried = replace(waiting, version=2, attempts=1)
        assert await quarantine.get(entry.id) == retried

        await quarantine.retry_failed(retried, next_attempt_at=None)
        assert await quarantine.get(entry.id) == replace(entry, version=3, attempts=2)


async def test_only_one_concurrent_retry_updates_the_same_version(
    event_models: DomainEventModelMapper,
    queue_request: AsyncContainer,
) -> None:
    factory = await queue_request.get(async_sessionmaker[WriteSession])
    mapper = await queue_request.get(InboxEventMapper)
    retry = await queue_request.get(TransactionRetry)
    due = datetime.now(UTC)

    async with factory.begin() as session:
        entry = await SQLAlchemyQuarantineAdapter(
            session, mapper, event_models
        ).register(
            kafka_record(), error_code="schema", barriers=BARRIERS, next_attempt_at=due
        )

    async def decide(next_attempt: datetime | None) -> None:
        async with factory.begin() as session:
            await SQLAlchemyQuarantineAdapter(
                session, mapper, event_models
            ).retry_failed(entry, next_attempt_at=next_attempt)

    results = await asyncio.gather(
        retry.run(lambda: decide(None)),
        retry.run(lambda: decide(due)),
        return_exceptions=True,
    )
    assert results.count(None) == 1
    assert (
        sum(isinstance(result, StaleQuarantineEntryException) for result in results)
        == 1
    )

    async with factory.begin() as session:
        saved = await SQLAlchemyQuarantineAdapter(session, mapper, event_models).get(
            entry.id
        )
        assert saved == replace(
            entry,
            version=1,
            attempts=1,
            status=QuarantineStatus.MANUAL
            if results[0] is None
            else QuarantineStatus.WAITING,
            next_attempt_at=None if results[0] is None else due,
        )


async def test_stale_admission_rolls_back_inbox_and_deliveries(
    queue_request: AsyncContainer, member_observed: GuildMemberObservedIntegrationEvent
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    due = datetime.now(UTC)

    async with session.begin():
        entry = await quarantine.register(
            kafka_record(), error_code="schema", barriers=BARRIERS, next_attempt_at=due
        )
        await quarantine.retry_failed(entry, next_attempt_at=due)

    with pytest.raises(StaleQuarantineEntryException):
        async with session.begin():
            await inbox.add(member_observed, subscription=InboxSubscription.COMMAND)
            await quarantine.admit(entry, event=member_observed)

    async with session.begin():
        assert await session.scalar(select(InboxMessageModel.event_id)) is None
        assert await session.scalar(select(InboxDeliveryModel.event_id)) is None
        assert await quarantine.get(entry.id) == replace(entry, version=1, attempts=1)


async def test_admission_requires_matching_content_and_all_subscriptions(
    queue_request: AsyncContainer, member_observed: GuildMemberObservedIntegrationEvent
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    event = replace(member_observed, joined_at=member_observed.observed_at)

    async with session.begin():
        entry = await quarantine.register(
            kafka_record(), error_code="schema", barriers=BARRIERS
        )

        with pytest.raises(QuarantineAdmissionException):
            await quarantine.admit(entry, event=event)

        await inbox.add(event, subscription=InboxSubscription.COMMAND)
        with pytest.raises(QuarantineAdmissionException):
            await quarantine.admit(entry, event=member_observed)

    with pytest.raises(QuarantineAdmissionException):
        async with session.begin():
            await session.execute(
                delete(InboxDeliveryModel).where(
                    InboxDeliveryModel.subscription == InboxSubscription.EVIDENCE
                )
            )
            await quarantine.admit(entry, event=event)

    async with session.begin():
        await quarantine.admit(entry, event=event)
        saved = await quarantine.get(entry.id)
        assert saved == replace(
            entry,
            version=1,
            attempts=1,
            status=QuarantineStatus.ADMITTED,
            admitted_event_id=event.event_id,
        )
        assert saved is not None

        with pytest.raises(InvalidQuarantineTransitionException):
            await quarantine.admit(saved, event=event)

        with pytest.raises(InvalidQuarantineTransitionException):
            await quarantine.resume(saved, next_attempt_at=datetime.now(UTC))

        with pytest.raises(InvalidQuarantineTransitionException):
            await quarantine.retry_failed(saved, next_attempt_at=None)
