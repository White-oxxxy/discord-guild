import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, func, select, text

from src.infra.adapters.inbox_outbox.adapters.quarantine import (
    SQLAlchemyQuarantineAdapter,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantinePendingException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import (
    Quarantine,
    QuarantineReader,
)
from src.infra.adapters.inbox_outbox.processors.quarantine import QuarantineProcessor
from src.infra.adapters.inbox_outbox.quarantine import (
    KafkaRecord,
    QuarantineEntry,
    QuarantineStatus,
)
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import register_due


async def _replay(app: AsyncContainer, entry: QuarantineEntry) -> None:
    async with app() as request:
        processor = await request.get(QuarantineProcessor)
        await processor.process(entry)


@pytest.mark.parametrize("concurrent", [False, True])
async def test_retry_and_kafka_redelivery_share_one_admission(
    consumer_app: AsyncContainer,
    assigned_generation: int,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    concurrent: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    records = await consumer_app.get(KafkaRecordCodec)
    reader = await consumer_app.get(QuarantineReader)

    async with session.begin():
        entry = await register_due(quarantine, collector_record)

    candidate = await reader.read_next(cursor=None)
    assert candidate is not None
    assert candidate.entry == entry

    async with consumer_app() as request:
        consumer = await request.get(CollectorConsumer)
        message = records.decode(collector_record)

        async def redeliver() -> None:
            try:
                await consumer.consume(message, generation=assigned_generation)
            except QuarantinePendingException:
                return

        if concurrent:
            await asyncio.gather(
                redeliver(),
                _replay(consumer_app, entry),
                _replay(consumer_app, entry),
            )

        else:
            with pytest.raises(QuarantinePendingException):
                await consumer.consume(message, generation=assigned_generation)
            await _replay(consumer_app, entry)

        await consumer.consume(message, generation=assigned_generation)

    assert await reader.read_next(cursor=None) is None

    async with session.begin():
        assert await quarantine.get(entry.id) == replace(
            entry,
            status=QuarantineStatus.ADMITTED,
            attempts=1,
            version=1,
            admitted_event_id=quarantined_member.event_id,
            next_attempt_at=None,
        )

        deliveries = (
            await session.execute(
                select(InboxDeliveryModel.subscription, InboxDeliveryModel.id).where(
                    InboxDeliveryModel.event_id == quarantined_member.event_id
                )
            )
        ).all()
        assert len(deliveries) == 2
        by_subscription = {item.subscription: item.id for item in deliveries}
        assert set(by_subscription) == {
            InboxSubscription.COMMAND,
            InboxSubscription.EVIDENCE,
        }
        assert (
            await session.scalar(
                select(InboxProcessingBarrierModel.command_delivery_id)
            )
            == by_subscription[InboxSubscription.COMMAND]
        )


@pytest.mark.parametrize("mismatch", ["record", "payload", "subscription"])
async def test_retry_requires_matching_event_and_all_subscriptions(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    mismatch: str,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)

    async with session.begin():
        if mismatch == "record":
            collector_record = replace(collector_record, key=b"wrong")

        elif mismatch == "payload":
            await inbox.add(
                replace(quarantined_member, user_id="99"),
                subscription=InboxSubscription.COMMAND,
            )

        else:
            await inbox.add(quarantined_member, subscription=InboxSubscription.COMMAND)
            await session.execute(
                delete(InboxDeliveryModel).where(
                    InboxDeliveryModel.subscription == InboxSubscription.EVIDENCE
                )
            )

        entry = await register_due(quarantine, collector_record)
        before = (await session.scalars(select(InboxDeliveryModel.id))).all()

    await _replay(consumer_app, entry)

    async with session.begin():
        assert await quarantine.get(entry.id) == replace(
            entry,
            status=QuarantineStatus.MANUAL,
            attempts=1,
            version=1,
            next_attempt_at=None,
        )
        after = (await session.scalars(select(InboxDeliveryModel.id))).all()
        assert sorted(before) == sorted(after)
        barrier = (await session.scalars(select(InboxProcessingBarrierModel))).one()
        assert barrier.command_delivery_id is None


async def test_stale_retry_rolls_back_inbox_and_preserves_new_decision(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)

    async with session.begin():
        entry = await register_due(quarantine, collector_record)
        await quarantine.retry_failed(entry, next_attempt_at=None)

    await _replay(consumer_app, entry)

    async with session.begin():
        assert await quarantine.get(entry.id) == replace(
            entry,
            status=QuarantineStatus.MANUAL,
            attempts=1,
            version=1,
            next_attempt_at=None,
        )
        assert await session.scalar(select(InboxMessageModel.event_id)) is None
        assert await session.scalar(select(InboxDeliveryModel.id)) is None


async def test_retry_after_serialization_conflict_does_not_decode_twice(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    decoder = await consumer_app.get(CollectorRecordDecoder)

    async with session.begin():
        entry = await register_due(quarantine, collector_record)

    original = SQLAlchemyQuarantineAdapter.admit
    writes = 0

    async def conflict(
        adapter: SQLAlchemyQuarantineAdapter,
        decision: QuarantineEntry,
        *,
        event: BaseIntegrationEvent,
    ) -> None:
        nonlocal writes
        writes += 1
        await original(adapter, decision, event=event)

        if writes == 1:
            await adapter._session.execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

    monkeypatch.setattr(SQLAlchemyQuarantineAdapter, "admit", conflict)

    with patch.object(CollectorRecordDecoder, "decode", wraps=decoder.decode) as decode:
        await _replay(consumer_app, entry)
        decode.assert_awaited_once()

    assert writes == 2

    async with session.begin():
        saved = await quarantine.get(entry.id)
        assert saved is not None
        assert saved.status is QuarantineStatus.ADMITTED
        assert saved.version == saved.attempts == 1
        assert len((await session.scalars(select(InboxDeliveryModel.id))).all()) == 2


async def test_retry_unknown_registry_id_reschedules_original_bytes(
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    collector_record: KafkaRecord,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    reader = await consumer_app.get(QuarantineReader)
    body = collector_record.payload
    assert body is not None
    unknown = body[:1] + (2**31 - 1).to_bytes(4, "big") + body[5:]

    async with session.begin():
        entry = await register_due(
            quarantine, replace(collector_record, payload=unknown)
        )

        before = await session.scalar(select(func.now()))
        assert before is not None

    await _replay(consumer_app, entry)
    assert await reader.read_next(cursor=None) is None

    async with session.begin():
        saved = await quarantine.get(entry.id)
        assert saved is not None and saved.next_attempt_at is not None
        assert saved == replace(
            entry, attempts=1, version=1, next_attempt_at=saved.next_attempt_at
        )
        after = await session.scalar(select(func.now()))
        assert after is not None
        assert (
            before + timedelta(seconds=30)
            <= saved.next_attempt_at
            <= after + timedelta(seconds=30)
        )
        assert await session.scalar(select(InboxMessageModel.event_id)) is None
