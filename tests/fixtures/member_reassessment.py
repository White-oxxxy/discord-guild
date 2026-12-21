import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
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
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberJoinedDomainEvent,
    MembershipCorrectedDomainEvent,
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
from src.domain.factories.member import MemberEventFactory
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import MemberJoinEvidence
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.event_store.processor import (
    MemberReassessmentProcessor,
    MemberReevaluationProcessor,
)
from src.infra.db.models.member_reassessment import (
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)
from tests.factories.history import observation, roles

MEMBER = StreamKey(
    aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
)
EVIDENCE = replace(MEMBER, aggregate_type=AggregateType.MEMBER_EVIDENCE)


@pytest.fixture
async def decision(queue_request: AsyncContainer) -> FinishMemberReconciliationCommand:
    return await _open_decision(queue_request, with_evidence=True)


async def _open_decision(
    queue_request: AsyncContainer, *, with_evidence: bool, guild_id: str = "11"
) -> FinishMemberReconciliationCommand:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    opening = await queue_request.get(OpenMemberReconciliationCommandHandler)
    key = MemberKey(
        guild_id=GuildDiscordIdValue(guild_id), user_id=UserDiscordIdValue("22")
    )

    async with session.begin():
        fact = GuildMemberJoinedDomainEvent(
            aggregate_id=await store.get_or_create_stream(
                replace(MEMBER, guild_id=guild_id)
            ),
            aggregate_version=AggregateVersion(1),
            observation=observation(key, 1),
        )
        at = fact.observation.observed_at - timedelta(seconds=1)
        await store.save([fact], expected_version=AggregateVersion.initial())

        if with_evidence:
            evidence = MemberJoinTimeObservedDomainEvent(
                aggregate_id=await store.get_or_create_stream(
                    replace(EVIDENCE, guild_id=guild_id)
                ),
                aggregate_version=AggregateVersion(1),
                key=fact.observation.key,
                evidence=MemberJoinEvidence(observation=fact.observation, joined_at=at),
            )
            await store.save([evidence], expected_version=AggregateVersion.initial())
        else:
            at = fact.observation.observed_at + timedelta(seconds=1)

        command = OpenMemberReconciliationCommand(
            guild_id=guild_id,
            user_id="22",
            fact_id=fact.id,
            expected_member_version=1,
            action="correct",
            occurred_at=at,
            evidence_ids=frozenset({fact.observation.observation_id}),
        )
        await opening.handle(command)

    return FinishMemberReconciliationCommand(
        guild_id=guild_id,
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
    return await _invalidate_evidence(queue_request, decision)


async def prepare_reassessment(
    request: AsyncContainer, guild_id: str
) -> ReassessMemberReconciliationCommand:
    opened = await _open_decision(request, with_evidence=True, guild_id=guild_id)
    return await _invalidate_evidence(request, opened)


async def _invalidate_evidence(
    queue_request: AsyncContainer,
    decision: FinishMemberReconciliationCommand,
) -> ReassessMemberReconciliationCommand:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    finish = await queue_request.get(FinishMemberReconciliationCommandHandler)

    async with session.begin():
        await finish.handle(decision)

    async with session.begin():
        evidence = await store.find_stream(
            replace(EVIDENCE, guild_id=decision.guild_id)
        )
        review = await store.find_stream(
            replace(
                MEMBER,
                guild_id=decision.guild_id,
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
    processor: MemberReassessmentProcessor | MemberReevaluationProcessor,
) -> ReassessmentJobStatus:
    async with asyncio.timeout(5):
        while (status := await processor.process_next()) is None:
            await asyncio.sleep(0.01)

    return status


@pytest.fixture
async def late_confirmation(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> MemberJoinTimeObservedDomainEvent:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)

    async with session.begin():
        member = await store.find_stream(MEMBER)
        evidence = await store.find_stream(EVIDENCE)
        assert member is not None and evidence is not None
        opening, correction = await store.load(member)
        assert isinstance(correction, MembershipCorrectedDomainEvent)
        assert correction.observation.observation_id == reassessment.result_event_id

        aggregate = GuildMemberAggregate.rehydrate([opening, correction])
        key = correction.observation.key
        second = observation(key, 3)
        third = observation(key, 4)

        for source, current in ((second, roles("33")), (third, roles("33", "44"))):
            for event in MemberEventFactory.role_changes(
                aggregate, source, opening.id, current
            ):
                aggregate.observe(event)

        await store.save(
            aggregate.pull_events(), expected_version=aggregate.loaded_version
        )

        observed = MemberJoinTimeObservedDomainEvent(
            aggregate_id=evidence,
            aggregate_version=AggregateVersion(3),
            key=key,
            evidence=MemberJoinEvidence(
                observation=second, joined_at=correction.occurred_at
            ),
        )
        withdrawn = MemberEvidenceInvalidatedDomainEvent(
            aggregate_id=evidence,
            aggregate_version=AggregateVersion(4),
            key=key,
            observation_id=second.observation_id,
            reason="withdrawn",
        )
        await store.save([observed, withdrawn], expected_version=AggregateVersion(2))

    return MemberJoinTimeObservedDomainEvent(
        aggregate_id=evidence,
        aggregate_version=AggregateVersion(5),
        key=key,
        evidence=MemberJoinEvidence(
            observation=third, joined_at=correction.occurred_at
        ),
    )


@pytest.fixture
async def ready_confirmation(
    late_confirmation: MemberJoinTimeObservedDomainEvent,
    queue_request: AsyncContainer,
) -> MemberJoinTimeObservedDomainEvent:
    loss = await queue_request.get(MemberReassessmentProcessor)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)

    for _ in range(2):
        assert await process_ready_job(loss) is ReassessmentJobStatus.COMPLETED

    async with session.begin():
        await store.save([late_confirmation], expected_version=AggregateVersion(4))
        jobs = list(await session.scalars(select(MemberReevaluationJobModel)))
        assert len(jobs) == 2
        assert jobs[0].opening_event_id == jobs[1].opening_event_id

    return late_confirmation


async def run_paused_worker(
    request: AsyncContainer,
    ready: asyncio.Event,
    resume: asyncio.Event,
    processor_type: type[MemberReassessmentProcessor]
    | type[MemberReevaluationProcessor],
) -> None:
    store = await request.get(EventStore)
    processor = await request.get(processor_type)
    load = store.load_many

    async def pause_after_read(
        aggregate_ids: list[EntityIdValue],
    ) -> dict[EntityIdValue, list[DomainEvent]]:
        histories = await load(aggregate_ids)

        if not ready.is_set():
            ready.set()
            await resume.wait()

        return histories

    with patch.object(store, "load_many", side_effect=pause_after_read):
        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED
