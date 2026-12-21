import asyncio
from dataclasses import replace
from datetime import timedelta

import pytest
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncSession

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
from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.domain.event.member import (
    GuildMemberJoinedDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
)
from src.domain.event_store.base import (
    AggregateType,
    EventStore,
    StreamKey,
)
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.reconciliation import MemberJoinEvidence
from src.infra.adapters.event_store.processor import MemberReassessmentProcessor
from src.infra.db.models.member_reassessment import ReassessmentJobStatus
from tests.factories.events import make_event

MEMBER = StreamKey(
    aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
)
EVIDENCE = replace(MEMBER, aggregate_type=AggregateType.MEMBER_EVIDENCE)


@pytest.fixture
async def decision(queue_request: AsyncContainer) -> FinishMemberReconciliationCommand:
    return await _open_decision(queue_request, with_evidence=True)


async def _open_decision(
    queue_request: AsyncContainer, *, with_evidence: bool
) -> FinishMemberReconciliationCommand:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    opening = await queue_request.get(OpenMemberReconciliationCommandHandler)
    fact = make_event(GuildMemberJoinedDomainEvent)
    assert isinstance(fact, GuildMemberJoinedDomainEvent)
    at = fact.observation.observed_at - timedelta(seconds=1)

    async with session.begin():
        fact.aggregate_id = await store.get_or_create_stream(MEMBER)
        fact.aggregate_version = AggregateVersion(1)
        await store.save([fact], expected_version=AggregateVersion.initial())

        if with_evidence:
            evidence = MemberJoinTimeObservedDomainEvent(
                aggregate_id=await store.get_or_create_stream(EVIDENCE),
                aggregate_version=AggregateVersion(1),
                key=fact.observation.key,
                evidence=MemberJoinEvidence(observation=fact.observation, joined_at=at),
            )
            await store.save([evidence], expected_version=AggregateVersion.initial())
        else:
            at = fact.observation.observed_at + timedelta(seconds=1)

        command = OpenMemberReconciliationCommand(
            guild_id="11",
            user_id="22",
            fact_id=fact.id,
            expected_member_version=1,
            action="correct",
            occurred_at=at,
            evidence_ids=frozenset({fact.observation.observation_id}),
        )
        await opening.handle(command)

    return FinishMemberReconciliationCommand(
        guild_id="11",
        user_id="22",
        decision_id=command.decision_id,
        expected_review_version=1,
        expected_evidence_version=int(with_evidence),
        decided_at=fact.observation.observed_at + timedelta(seconds=1),
    )


@pytest.fixture
async def reassessment(
    queue_request: AsyncContainer,
    decision: FinishMemberReconciliationCommand,
) -> ReassessMemberReconciliationCommand:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    finish = await queue_request.get(FinishMemberReconciliationCommandHandler)

    async with session.begin():
        await finish.handle(decision)

    async with session.begin():
        evidence = await store.find_stream(EVIDENCE)
        review = await store.find_stream(
            replace(
                MEMBER,
                aggregate_type=AggregateType.MEMBER_RECONCILIATION,
                entity_id=str(decision.decision_id),
            )
        )
        assert evidence is not None and review is not None
        _, result = await store.load(review)
        assert isinstance(result, MemberReconciliationAcceptedDomainEvent)
        (source,) = await store.load(evidence)
        assert isinstance(source, MemberJoinTimeObservedDomainEvent)

        trigger = MemberEvidenceInvalidatedDomainEvent(
            aggregate_id=evidence,
            aggregate_version=AggregateVersion(2),
            key=source.key,
            observation_id=source.evidence.observation.observation_id,
            reason="incorrect_source",
        )
        await store.save([trigger], expected_version=AggregateVersion(1))

    return ReassessMemberReconciliationCommand(
        guild_id=decision.guild_id,
        user_id=decision.user_id,
        decision_id=decision.decision_id,
        result_event_id=result.id,
        trigger_event_id=trigger.id,
        decided_at=decision.decided_at + timedelta(seconds=1),
    )


async def process_ready_job(
    processor: MemberReassessmentProcessor,
) -> ReassessmentJobStatus:
    async with asyncio.timeout(5):
        while (status := await processor.process_next()) is None:
            await asyncio.sleep(0.01)

    return status
