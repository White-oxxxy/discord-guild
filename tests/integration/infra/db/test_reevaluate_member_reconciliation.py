import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch
from uuid import uuid4

import pytest
from alembic import command as alembic
from alembic.config import Config
from dishka import AsyncContainer
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.application.command.member.reassess_member_reconciliation.handler import (
    ReassessMemberReconciliationCommandHandler,
)
from src.application.command.member.reevaluate_member_reconciliation.command import (
    ReevaluateMemberReconciliationCommand,
)
from src.application.command.member.reevaluate_member_reconciliation.handler import (
    ReevaluateMemberReconciliationCommandHandler,
)
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.member import (
    MemberFactTimeRevokedDomainEvent,
    MembershipCorrectedDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
)
from src.domain.event_store.base import (
    EventStore,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.member.base import Source
from src.domain.values.member.reconciliation import MemberJoinEvidence
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.event_store.reevaluation import MemberReevaluationQueue
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reassessment import (
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.member_reconciliation import MemberOpenReconciliationModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.projections.member_open_reconciliation import (
    MemberOpenReconciliationProjection,
)
from tests.factories.history import observation, roles
from tests.fixtures.member_reassessment import (
    EVIDENCE,
    MEMBER,
)


@pytest.mark.migrated_queue
async def test_reevaluation_rolls_back_and_publishes_late_confirmation_once(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    loss = await queue_request.get(ReassessMemberReconciliationCommandHandler)
    handler = await queue_request.get(ReevaluateMemberReconciliationCommandHandler)
    journal = await queue_request.get(MemberHistoryReader)
    outbox = await queue_request.get(Outbox)
    projection = await queue_request.get(MemberOpenReconciliationProjection)
    active = select(MemberOpenReconciliationModel.opening_event_id)
    jobs = select(MemberReevaluationJobModel.trigger_event_id)

    async with session.begin():
        await loss.handle(reassessment)

    async with session.begin():
        member = await store.find_stream(MEMBER)
        evidence = await store.find_stream(EVIDENCE)
        assert member is not None and evidence is not None
        history = await store.load(member)
        fact, correction, revoked = history
        assert isinstance(correction, MembershipCorrectedDomainEvent)
        assert isinstance(revoked, MemberFactTimeRevokedDomainEvent)
        linked = await session.scalar(
            select(DomainEventModel.aggregate_id).where(
                DomainEventModel.event_id == revoked.observation.observation_id
            )
        )
        assert linked is not None
        review = EntityIdValue(linked)
        (opened,) = await store.load(review)
        assert isinstance(opened, MemberReassessmentOpenedDomainEvent)
        later = replace(observation(opened.key, 6), source=Source.RECONCILIATION)
        command = ReevaluateMemberReconciliationCommand(
            guild_id="11",
            user_id="22",
            decision_id=opened.decision_id,
            decided_at=later.observed_at,
        )
        confirmation = MemberJoinTimeObservedDomainEvent(
            aggregate_id=evidence,
            aggregate_version=AggregateVersion(3),
            key=opened.key,
            evidence=MemberJoinEvidence(
                observation=later, joined_at=correction.occurred_at
            ),
        )
        await store.save([confirmation], expected_version=AggregateVersion(2))

    async with session.begin():
        await handler.handle(command)
        assert await store.load(review) == [opened]
        assert await store.load(member) == history
        assert list(await session.scalars(active)) == [opened.id]
        assert set(await session.scalars(jobs)) == {opened.id, confirmation.id}
        aggregate = GuildMemberAggregate.rehydrate(history)

        for event in MemberEventFactory.role_changes(
            aggregate, later, fact.id, roles("33")
        ):
            aggregate.observe(event)

        await store.save(
            aggregate.pull_events(), expected_version=aggregate.loaded_version
        )

    async with session.begin():
        before = await store.load(member)
        triggers = {opened.id, confirmation.id, before[-1].id}
        assert set(await session.scalars(jobs)) == triggers
        position = await journal.latest_position("11")
        published = set(await session.scalars(select(OutboxMessageModel.event_id)))

    with (
        patch.object(outbox, "add_many", side_effect=RuntimeError("outbox failure")),
        pytest.raises(RuntimeError, match="outbox failure"),
    ):
        async with session.begin():
            await handler.handle(command)

    async with session.begin():
        assert await store.load(review) == [opened]
        assert await store.load(member) == before
        assert list(await session.scalars(active)) == [opened.id]
        assert set(await session.scalars(jobs)) == triggers
        assert await journal.latest_position("11") == position
        assert (
            set(await session.scalars(select(OutboxMessageModel.event_id))) == published
        )

    async with session.begin():
        await handler.handle(command)

    async with session.begin():
        await handler.handle(
            replace(command, decided_at=command.decided_at + timedelta(seconds=1))
        )
        assert await session.scalar(active) is None
        await projection.rebuild(opened.key)
        assert await session.scalar(active) is None
        assert set(await session.scalars(jobs)) == triggers
        _, added, result = await store.load(review)
        assert isinstance(added, MemberReconciliationEvidenceAddedDomainEvent)
        assert added.evidence_id == later.observation_id
        assert isinstance(result, MemberReconciliationAcceptedDomainEvent)
        assert result.review_version == AggregateVersion(2)
        assert result.member_version == AggregateVersion(len(before))
        assert result.evidence_version == AggregateVersion(3)
        after = await store.load(member)
        assert after[:-1] == before
        restored = GuildMemberAggregate.rehydrate(after)
        assert restored.joined_at == correction.occurred_at
        assert restored.roles == roles("33")
        assert await journal.latest_position("11") == position + 1
        (revision,) = await journal.read_page(
            "11", after=position, through=position + 1, limit=1
        )
        assert revision.revision == revoked.revision + 1
        assert revision.fact_id == fact.id
        assert revision.occurred_at == correction.occurred_at
        assert revision.supporting_observation_ids[-1] == result.id
        assert set(
            await session.scalars(select(OutboxMessageModel.event_id))
        ) == published | {revision.event_id}

    config = Config("alembic.ini")
    await asyncio.to_thread(alembic.downgrade, config, "0016")
    await asyncio.to_thread(alembic.upgrade, config, "head")

    async with session.begin():
        assert await session.scalar(active) is None
        assert await session.scalar(jobs) is None


@pytest.mark.migrated_queue
async def test_open_review_migration_rebuild_and_trigger_scope(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    loss = await queue_request.get(ReassessMemberReconciliationCommandHandler)
    projection = await queue_request.get(MemberOpenReconciliationProjection)
    queue = await queue_request.get(MemberReevaluationQueue)
    active = select(MemberOpenReconciliationModel.opening_event_id)
    jobs = select(MemberReevaluationJobModel.trigger_event_id)

    with pytest.raises(RuntimeError, match="interrupt opening"):
        async with session.begin():
            await loss.handle(reassessment)
            assert await session.scalar(active) is not None
            assert await session.scalar(jobs) is not None
            raise RuntimeError("interrupt opening")

    async with session.begin():
        assert await session.scalar(active) is None
        assert await session.scalar(jobs) is None
        await loss.handle(reassessment)
        (identity,) = await session.scalars(active)
        assert list(await session.scalars(jobs)) == [identity]

    config = Config("alembic.ini")
    await asyncio.to_thread(alembic.downgrade, config, "0016")
    await asyncio.to_thread(alembic.upgrade, config, "head")

    async with session.begin():
        (review,) = await session.scalars(select(MemberOpenReconciliationModel))
        assert review.opening_event_id == identity
        assert review.guild_id == "11" and review.user_id == "22"
        period = review.membership_id
        (job,) = await session.scalars(select(MemberReevaluationJobModel))
        assert job.opening_event_id == job.trigger_event_id == identity
        job.status = ReassessmentJobStatus.COMPLETED
        job.attempts = 1

    async with session.begin():
        member = await store.find_stream(MEMBER)
        evidence = await store.find_stream(EVIDENCE)
        assert member is not None and evidence is not None
        fact, correction, revoked = await store.load(member)
        assert fact.id == period
        original, invalidated = await store.load(evidence)
        assert isinstance(original, MemberJoinTimeObservedDomainEvent)
        assert isinstance(invalidated, MemberEvidenceInvalidatedDomainEvent)
        key = original.key
        await session.execute(delete(MemberOpenReconciliationModel))

        for _ in range(2):
            await projection.rebuild(key)
            assert list(await session.scalars(active)) == [identity]

        other = replace(key, user_id=UserDiscordIdValue("23"))
        await projection.rebuild(other)
        assert list(await session.scalars(active)) == [identity]

        confirmation = MemberPresenceConfirmedDomainEvent(
            aggregate_id=evidence,
            key=key,
            membership_id=uuid4(),
            original_observation_id=original.evidence.observation.observation_id,
            evidence=original.evidence,
        )
        await queue.enqueue([confirmation, replace(invalidated, key=other)])
        assert list(await session.scalars(jobs)) == [identity]

        for _ in range(2):
            await queue.enqueue([invalidated, original])

        assert set(await session.scalars(jobs)) == {
            identity,
            original.id,
            invalidated.id,
        }
        saved = await session.get(
            MemberReevaluationJobModel, (identity, identity), populate_existing=True
        )
        assert saved is not None and saved.status is ReassessmentJobStatus.COMPLETED
        assert saved.attempts == 1
        assert await store.load(member) == [fact, correction, revoked]
