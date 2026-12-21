import asyncio
from dataclasses import replace
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.add_member_reconciliation_evidence.command import (
    AddMemberReconciliationEvidenceCommand,
)
from src.application.command.member.add_member_reconciliation_evidence.handler import (
    AddMemberReconciliationEvidenceCommandHandler,
)
from src.application.command.member.finish_member_reconciliation.command import (
    FinishMemberReconciliationCommand,
)
from src.application.command.member.finish_member_reconciliation.handler import (
    FinishMemberReconciliationCommandHandler,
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
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.event.member import GuildMemberJoinedDomainEvent
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import (
    CorruptedStreamException,
    InvalidEventBatchException,
    OptimisticLockException,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import Source
from src.domain.values.member.reconciliation import MemberJoinEvidence
from src.domain.values.user import UserDiscordIdValue
from src.infra.db.models.event_store import EventSequenceEntryModel, EventSequenceModel
from src.infra.db.models.member_reassessment import MemberReassessmentJobModel
from src.infra.db.models.member_reconciliation import (
    MemberReconciliationDependencyModel,
)
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.projections.member_reconciliation import MemberReconciliationProjection
from tests.factories.events import make_event
from tests.factories.history import observation, roles
from tests.fixtures.member_reassessment import EVIDENCE, MEMBER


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


@pytest.mark.migrated_queue
async def test_add_and_finish_join_review_after_role_change(
    queue_request: AsyncContainer,
    decision: FinishMemberReconciliationCommand,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    opening = await queue_request.get(OpenMemberReconciliationCommandHandler)
    addition = await queue_request.get(AddMemberReconciliationEvidenceCommandHandler)
    finish = await queue_request.get(FinishMemberReconciliationCommandHandler)
    key = replace(
        MEMBER,
        aggregate_type=AggregateType.MEMBER_RECONCILIATION,
        entity_id=str(decision.decision_id),
    )

    async with session.begin():
        member = await store.find_stream(MEMBER)
        evidence = await store.find_stream(EVIDENCE)
        review = await store.find_stream(key)
        assert member is not None and evidence is not None and review is not None
        (fact,) = await store.load(member)
        (original,) = await store.load(evidence)
        assert isinstance(original, MemberJoinTimeObservedDomainEvent)

        aggregate = GuildMemberAggregate.rehydrate([fact])
        seen = replace(observation(original.key, 3), source=Source.RECONCILIATION)

        for event in MemberEventFactory.role_changes(
            aggregate, seen, fact.id, roles("33")
        ):
            aggregate.observe(event)

        await store.save(
            aggregate.pull_events(), expected_version=aggregate.loaded_version
        )
        confirmation = MemberJoinTimeObservedDomainEvent(
            aggregate_id=evidence,
            aggregate_version=AggregateVersion(2),
            key=original.key,
            evidence=MemberJoinEvidence(
                observation=seen, joined_at=original.evidence.joined_at
            ),
        )
        await store.save([confirmation], expected_version=AggregateVersion(1))

    stale = OpenMemberReconciliationCommand(
        guild_id="11",
        user_id="22",
        fact_id=fact.id,
        expected_member_version=1,
        action="correct",
        evidence_ids=frozenset({original.evidence.observation.observation_id}),
        occurred_at=original.evidence.joined_at,
    )
    add = AddMemberReconciliationEvidenceCommand(
        guild_id="11",
        user_id="22",
        decision_id=decision.decision_id,
        expected_review_version=1,
        evidence_id=seen.observation_id,
    )
    decision = replace(
        decision,
        expected_review_version=2,
        expected_evidence_version=2,
        decided_at=seen.observed_at,
    )

    async with session.begin():
        with pytest.raises(MemberReviewConflictException):
            await opening.handle(stale)

        await addition.handle(add)

    async with session.begin():
        await finish.handle(decision)

    async with session.begin():
        await addition.handle(add)
        await finish.handle(decision)
        restored = MemberReconciliationAggregate.rehydrate(await store.load(review))
        assert restored.proposal is not None
        assert restored.proposal.expected_version == AggregateVersion(1)
        result = restored.result
        assert isinstance(result, MemberReconciliationAcceptedDomainEvent)
        assert result.member_version == AggregateVersion(2)
        assert result.supports is not None
        assert {
            item.observation_id for item in result.supports
        } == restored.evidence_ids
        history = await store.load(member)
        assert len(history) == 3
        current = GuildMemberAggregate.rehydrate(history)
        assert current.roles == roles("33")
        assert current.joined_at == original.evidence.joined_at
        assert len(list(await session.scalars(select(OutboxMessageModel)))) == 1

        trigger = MemberEvidenceInvalidatedDomainEvent(
            aggregate_id=evidence,
            aggregate_version=AggregateVersion(3),
            key=original.key,
            observation_id=seen.observation_id,
            reason="incorrect_source",
        )
        await store.save([trigger], expected_version=AggregateVersion(2))

    config = Config("alembic.ini")
    await asyncio.to_thread(command.downgrade, config, "0014")
    await asyncio.to_thread(command.upgrade, config, "head")

    projection = await queue_request.get(MemberReconciliationProjection)

    async with session.begin():
        dependency = await session.get(MemberReconciliationDependencyModel, result.id)
        assert dependency is not None
        assert dependency.time_event_id == history[-1].id
        assert dependency.membership_id == fact.id
        assert (
            await session.get(MemberReassessmentJobModel, (result.id, trigger.id))
            is not None
        )

        await projection.rebuild(original.key, store)
        rebuilt = await session.get(MemberReconciliationDependencyModel, result.id)
        assert rebuilt is not None
        assert rebuilt.time_event_id == history[-1].id

        misplaced = replace(history[-1], aggregate_version=AggregateVersion(2))

        with pytest.raises(CorruptedStreamException):
            await projection.apply([result, misplaced])
