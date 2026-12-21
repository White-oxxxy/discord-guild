from dataclasses import replace
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.add_member_reconciliation_evidence.command import (
    AddMemberReconciliationEvidenceCommand,
)
from src.application.command.member.add_member_reconciliation_evidence.handler import (
    AddMemberReconciliationEvidenceCommandHandler,
)
from src.application.command.member.open_member_reconciliation.command import (
    OpenMemberReconciliationCommand,
)
from src.application.command.member.open_member_reconciliation.handler import (
    OpenMemberReconciliationCommandHandler,
)
from src.application.command.member.review.exception import (
    MemberReviewConflictException,
)
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.event.member import GuildMemberJoinedDomainEvent
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import (
    InvalidEventBatchException,
    OptimisticLockException,
)
from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.user import UserDiscordIdValue
from src.infra.db.models.event_store import EventSequenceEntryModel, EventSequenceModel
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.events import make_event


async def test_review_stream_is_private_versioned_and_bound_to_one_member(
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    opening = make_event(MemberReconciliationOpenedDomainEvent)
    assert isinstance(opening, MemberReconciliationOpenedDomainEvent)
    key = StreamKey(
        aggregate_type=AggregateType.MEMBER_RECONCILIATION,
        guild_id=opening.key.guild_id.value,
        entity_id=str(opening.decision_id),
    )

    async with session.begin():
        stream = await store.get_or_create_stream(key)
        opening.aggregate_id = stream
        review = MemberReconciliationAggregate(id=stream)
        review.observe(opening)
        assert (
            await store.save(
                review.pull_events(), expected_version=review.loaded_version
            )
            == []
        )

    added = MemberReconciliationEvidenceAddedDomainEvent(
        aggregate_id=stream,
        decision_id=opening.decision_id,
        key=opening.key,
        evidence_id=uuid4(),
        aggregate_version=AggregateVersion(2),
    )
    foreign = replace(added, key=replace(opening.key, user_id=UserDiscordIdValue("33")))

    with pytest.raises(InvalidEventBatchException):
        async with session.begin():
            await store.save([foreign], expected_version=AggregateVersion(1))

    async with session.begin():
        assert await store.find_stream(key) == stream
        assert await store.find_stream(replace(key, guild_id="33")) is None
        assert (
            await store.find_stream(replace(key, entity_id=str(uuid7_native()))) is None
        )

        pending = MemberReconciliationAggregate.rehydrate(await store.load(stream))
        pending.observe(added)
        result = MemberReconciliationRejectedDomainEvent(
            aggregate_id=stream,
            decision_id=opening.decision_id,
            key=opening.key,
            decided_at=opening.created_at,
            reason="fact_not_active",
            review_version=pending.current_version,
            evidence_version=AggregateVersion(0),
        )
        pending.observe(result)
        assert (
            await store.save(
                pending.pull_events(), expected_version=pending.loaded_version
            )
            == []
        )

    with pytest.raises(OptimisticLockException):
        async with session.begin():
            await store.save(
                [replace(added, evidence_id=uuid4())],
                expected_version=AggregateVersion(1),
            )

    with pytest.raises(InvalidEventBatchException):
        async with session.begin():
            await store.save(
                [
                    replace(
                        added,
                        evidence_id=uuid4(),
                        aggregate_version=AggregateVersion(4),
                    )
                ],
                expected_version=AggregateVersion(3),
            )

    async with session.begin():
        assert await store.load(stream, through_version=AggregateVersion(2)) == [
            opening,
            added,
        ]
        history = (await store.load_many([stream]))[stream]
        assert history == [opening, added, result]
        restored = MemberReconciliationAggregate.rehydrate(history)
        assert restored.result == result
        assert restored.loaded_version == AggregateVersion(3)
        assert restored.evidence_ids == opening.proposal.evidence_ids | {
            added.evidence_id
        }
        assert restored.pull_events() == []
        assert await session.scalar(select(EventSequenceModel)) is None
        assert await session.scalar(select(EventSequenceEntryModel)) is None
        assert await session.scalar(select(OutboxMessageModel)) is None


async def test_open_and_extend_review_from_stored_observations(
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    opening = await queue_request.get(OpenMemberReconciliationCommandHandler)
    addition = await queue_request.get(AddMemberReconciliationEvidenceCommandHandler)
    key = StreamKey(
        aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
    )
    fact = make_event(GuildMemberJoinedDomainEvent)
    evidence = make_event(MemberJoinTimeObservedDomainEvent)
    assert isinstance(fact, GuildMemberJoinedDomainEvent)
    assert isinstance(evidence, MemberJoinTimeObservedDomainEvent)

    async with session.begin():
        fact.aggregate_id = await store.get_or_create_stream(key)
        fact.aggregate_version = AggregateVersion(1)
        await store.save([fact], expected_version=AggregateVersion.initial())
        evidence.aggregate_id = await store.get_or_create_stream(
            replace(key, aggregate_type=AggregateType.MEMBER_EVIDENCE)
        )
        evidence.aggregate_version = AggregateVersion(1)
        await store.save([evidence], expected_version=AggregateVersion.initial())

    command = OpenMemberReconciliationCommand(
        guild_id="11",
        user_id="22",
        fact_id=fact.id,
        expected_member_version=1,
        action="correct",
        evidence_ids=frozenset({fact.observation.observation_id}),
        occurred_at=evidence.evidence.joined_at,
    )
    add = AddMemberReconciliationEvidenceCommand(
        guild_id="11",
        user_id="22",
        decision_id=command.decision_id,
        expected_review_version=1,
        evidence_id=evidence.evidence.observation.observation_id,
    )
    review_key = replace(
        key,
        aggregate_type=AggregateType.MEMBER_RECONCILIATION,
        entity_id=str(command.decision_id),
    )

    async with session.begin():
        await opening.handle(command)

    async with session.begin():
        await addition.handle(add)

    async with session.begin():
        await store.save(
            [
                MemberEvidenceInvalidatedDomainEvent(
                    aggregate_id=evidence.aggregate_id,
                    aggregate_version=AggregateVersion(2),
                    key=evidence.key,
                    observation_id=add.evidence_id,
                    reason="incorrect_source",
                )
            ],
            expected_version=AggregateVersion(1),
        )

    async with session.begin():
        await opening.handle(command)
        await addition.handle(add)
        stream = await store.find_stream(review_key)
        assert stream is not None
        review = MemberReconciliationAggregate.rehydrate(await store.load(stream))
        assert review.decision_id == command.decision_id
        assert review.loaded_version == AggregateVersion(2)
        assert review.evidence_ids == command.evidence_ids | {add.evidence_id}
        assert review.result is None
        assert await store.load(fact.aggregate_id) == [fact]
        assert len((await session.scalars(select(EventSequenceEntryModel))).all()) == 1
        assert await session.scalar(select(OutboxMessageModel)) is None

        changed = replace(
            command,
            decision_id=uuid7_native(),
            evidence_ids=frozenset({add.evidence_id}),
        )

        with pytest.raises(MemberReviewConflictException):
            await opening.handle(changed)

        assert (
            await store.find_stream(
                replace(review_key, entity_id=str(changed.decision_id))
            )
            is None
        )
