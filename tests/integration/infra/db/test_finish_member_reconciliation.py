import asyncio
from dataclasses import replace
from datetime import timedelta
from unittest.mock import DEFAULT, patch
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from dishka import AsyncContainer
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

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
from src.application.command.member.reassess_member_reconciliation.handler import (
    ReassessMemberReconciliationCommandHandler,
)
from src.application.command.member.review.exception import (
    MemberReviewConflictException,
)
from src.application.ports.readers.member_history.reader import MemberHistoryReader
from src.bootstrap.ioc.container import create_container
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.event.member import (
    GuildMemberJoinedDomainEvent,
    GuildMemberLeftDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberRoleEndingTimeConfirmedDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipCorrectedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReassessmentTriggeredDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
)
from src.domain.event_store.base import (
    AggregateType,
    EventStore,
    StreamAppend,
)
from src.domain.event_store.exception import OptimisticLockException
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import MemberKey, Source
from src.domain.values.member.reconciliation import MemberJoinEvidence
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.event_store.processor import MemberReassessmentProcessor
from src.infra.adapters.event_store.reassessment import MemberReassessmentQueue
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.models.member_audit import MemberAuditEvidenceModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    ReassessmentJobStatus,
)
from src.infra.db.models.member_reconciliation import (
    MemberReconciliationDependencyModel,
)
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.projections.member_reconciliation import MemberReconciliationProjection
from src.infra.readers.member_reconciliation import (
    MemberReconciliationDependencyReader,
    ReconciliationCandidate,
)
from tests.factories.events import make_event
from tests.factories.history import observation, roles
from tests.fixtures.member_reassessment import (
    EVIDENCE,
    MEMBER,
    _open_decision,
    process_ready_job,
)
from tests.ioc.database import engine_provider


async def test_finish_rolls_back_both_streams_then_publishes_once(
    decision: FinishMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    finish = await queue_request.get(FinishMemberReconciliationCommandHandler)
    outbox = await queue_request.get(Outbox)
    journal = await queue_request.get(MemberHistoryReader)
    key = replace(
        MEMBER,
        aggregate_type=AggregateType.MEMBER_RECONCILIATION,
        entity_id=str(decision.decision_id),
    )

    async with session.begin():
        review = await store.find_stream(key)
        member = await store.find_stream(MEMBER)
        evidence = await store.find_stream(EVIDENCE)
        assert member is not None and review is not None and evidence is not None
        before = await store.load_many([member, review, evidence])
        timestamp = select(AggregateStreamModel.updated_at).where(
            AggregateStreamModel.aggregate_id == evidence.value
        )
        updated_at = await session.scalar(timestamp)

    async def interrupt(events: tuple[BaseIntegrationEvent, ...]) -> None:
        (event,) = events
        await outbox.add(event)
        assert await journal.latest_position("11") == 2
        assert len(await store.load(review)) == 2
        assert (
            await session.scalar(select(MemberReconciliationDependencyModel))
            is not None
        )
        raise RuntimeError("interrupt decision")

    with (
        patch.object(outbox, "add_many", side_effect=interrupt),
        pytest.raises(RuntimeError, match="interrupt decision"),
    ):
        async with session.begin():
            await finish.handle(decision)

    async with session.begin():
        assert await store.load_many([member, review, evidence]) == before
        assert await session.scalar(select(MemberReconciliationDependencyModel)) is None
        assert await journal.latest_position("11") == 1
        assert await session.scalar(select(OutboxMessageModel)) is None

    async with session.begin():
        await finish.handle(decision)

    async with session.begin():
        await finish.handle(decision)
        after = await store.load_many([member, review, evidence])
        result = MemberReconciliationAggregate.rehydrate(after[review]).result
        assert isinstance(result, MemberReconciliationAcceptedDomainEvent)
        assert result.review_version == result.evidence_version == AggregateVersion(1)
        assert after[evidence] == before[evidence]
        assert await session.scalar(timestamp) == updated_at
        fact, correction = after[member]
        assert isinstance(correction, MembershipCorrectedDomainEvent)
        assert correction.fact_id == fact.id
        assert correction.observation.observation_id == result.id
        assert await journal.latest_position("11") == 2
        (revision,) = await journal.read_page("11", after=1, through=2, limit=1)
        assert revision.supporting_observation_ids == (result.id,)
        assert revision.occurred_at == correction.occurred_at
        assert list(await session.scalars(select(OutboxMessageModel.event_id))) == [
            revision.event_id
        ]


async def test_finish_completes_two_role_endings_without_evidence_stream(
    queue_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    opening = await queue_request.get(OpenMemberReconciliationCommandHandler)
    finish = await queue_request.get(FinishMemberReconciliationCommandHandler)
    journal = await queue_request.get(MemberHistoryReader)
    departure = observation(member_key, 6)

    async with session.begin():
        member = GuildMemberAggregate(id=await store.get_or_create_stream(MEMBER))

        for event in MemberEventFactory.from_observation(
            member, observation(member_key, 2), joined=False, roles=roles("33", "44")
        ):
            member.observe(event)

        assert member.membership_id is not None
        group = MemberEventFactory.departure(member, departure, member.membership_id)
        left = group[-1]
        assert isinstance(left, GuildMemberLeftDomainEvent)
        left.occurred_at = departure.observed_at - timedelta(seconds=1)

        for event in group:
            member.observe(event)

        await store.save(
            member.pull_events(), expected_version=AggregateVersion.initial()
        )
        start = await journal.latest_position("11")
        command = OpenMemberReconciliationCommand(
            guild_id="11",
            user_id="22",
            fact_id=left.id,
            expected_member_version=member.current_version.value,
            action="complete_role_endings",
            occurred_at=left.occurred_at,
            evidence_ids=frozenset({departure.observation_id}),
        )
        await opening.handle(command)

    decision = FinishMemberReconciliationCommand(
        guild_id="11",
        user_id="22",
        decision_id=command.decision_id,
        expected_review_version=1,
        expected_evidence_version=0,
        decided_at=departure.observed_at + timedelta(seconds=1),
    )

    async with session.begin():
        await finish.handle(decision)

    async with session.begin():
        await finish.handle(decision)
        evidence = await store.find_stream(EVIDENCE)
        assert evidence is not None
        assert await store.load(evidence) == []

        history = await store.load(member.id)
        assert len(history) == command.expected_member_version + 2
        for revision, ending in zip(history[-2:], group[:-1], strict=True):
            assert isinstance(revision, MemberRoleEndingTimeConfirmedDomainEvent)
            assert revision.fact_id == ending.id
            assert revision.departure_fact_id == left.id
            assert revision.occurred_at == left.occurred_at

        assert await journal.latest_position("11") == start + 2
        rows = await journal.read_page("11", after=start, through=start + 2, limit=2)
        assert [row.fact_id for row in rows] == [event.id for event in group[:-1]]
        assert set(await session.scalars(select(OutboxMessageModel.event_id))) == {
            row.event_id for row in rows
        }


async def test_serialization_failure_repeats_the_entire_decision(
    decision: FinishMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    finish = await queue_request.get(FinishMemberReconciliationCommandHandler)
    store = await queue_request.get(EventStore)
    journal = await queue_request.get(MemberHistoryReader)
    retry = await queue_request.get(TransactionRetry)
    attempts = 0

    async def execute() -> None:
        nonlocal attempts

        async with session.begin():
            attempts += 1
            assert await journal.latest_position("11") == 1
            assert await session.scalar(select(OutboxMessageModel)) is None

            await finish.handle(decision)

            assert await journal.latest_position("11") == 2

            if attempts == 1:
                await session.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )

    await retry.run(execute)
    assert attempts == 2

    async with session.begin():
        review = await store.find_stream(
            replace(
                MEMBER,
                aggregate_type=AggregateType.MEMBER_RECONCILIATION,
                entity_id=str(decision.decision_id),
            )
        )
        assert review is not None
        _, result = await store.load(review)
        assert isinstance(result, MemberReconciliationAcceptedDomainEvent)
        (revision,) = await journal.read_page("11", after=1, through=2, limit=1)
        assert revision.supporting_observation_ids == (result.id,)
        assert list(await session.scalars(select(OutboxMessageModel.event_id))) == [
            revision.event_id
        ]


@pytest.mark.parametrize("change", ["invalidate", "first_evidence", "member", "review"])
async def test_finish_rechecks_committed_change_before_save(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    change: str,
) -> None:
    decision = await _open_decision(
        queue_request, with_evidence=change in {"invalidate", "review"}
    )
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    finish = await queue_request.get(FinishMemberReconciliationCommandHandler)
    retry = await queue_request.get(TransactionRetry)
    journal = await queue_request.get(MemberHistoryReader)
    key = replace(
        MEMBER,
        aggregate_type=AggregateType.MEMBER_RECONCILIATION,
        entity_id=str(decision.decision_id),
    )

    async with session.begin():
        member = await store.find_stream(MEMBER)
        review = await store.find_stream(key)
        assert member is not None and review is not None
        (fact,) = await store.load(member)
        assert isinstance(fact, GuildMemberJoinedDomainEvent)

    async def execute() -> None:
        async with session.begin():
            await finish.handle(decision)

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        other = await request.get(EventStore)
        writer = await request.get(AsyncSession)

        committed = False

        async def commit_change(*args: object, **kwargs: object) -> object:
            nonlocal committed

            if committed:
                return DEFAULT

            async with writer.begin():
                owner = fact.observation.key

                if change == "member":
                    event = GuildMemberLeftDomainEvent(
                        aggregate_id=member,
                        membership_id=fact.id,
                        observation=observation(owner, 2),
                    )
                elif change == "review":
                    event = MemberReconciliationEvidenceAddedDomainEvent(
                        aggregate_id=review,
                        key=owner,
                        decision_id=decision.decision_id,
                        evidence_id=uuid4(),
                    )
                elif change == "invalidate":
                    stream = await other.find_stream(EVIDENCE)
                    assert stream is not None
                    event = MemberEvidenceInvalidatedDomainEvent(
                        aggregate_id=stream,
                        key=owner,
                        observation_id=fact.observation.observation_id,
                        reason="incorrect_source",
                    )
                else:
                    event = MemberJoinTimeObservedDomainEvent(
                        aggregate_id=await other.get_or_create_stream(EVIDENCE),
                        key=owner,
                        evidence=MemberJoinEvidence(
                            observation=fact.observation,
                            joined_at=fact.observation.observed_at,
                        ),
                    )

                version = AggregateVersion(0 if change == "first_evidence" else 1)
                event.aggregate_version = version.bump()
                await other.save([event], expected_version=version)

            committed = True
            return DEFAULT

        with patch.object(
            store, "save_batch", wraps=store.save_batch, side_effect=commit_change
        ) as save:
            if change == "member":
                try:
                    await retry.run(execute)
                except OptimisticLockException:
                    await retry.run(execute)

                assert save.await_count == 2

            else:
                with pytest.raises(
                    (MemberReviewConflictException, OptimisticLockException)
                ):
                    await retry.run(execute)

                save.assert_awaited_once()

        assert committed

    async with session.begin():
        history = await store.load(review)
        result = MemberReconciliationAggregate.rehydrate(history).result

        if change == "member":
            assert isinstance(result, MemberReconciliationRejectedDomainEvent)
            assert result.member_version == AggregateVersion(2)
            assert result.reason == "invalid_time_order"
        else:
            assert result is None

        assert len(history) == (2 if change in {"review", "member"} else 1)
        assert len(await store.load(member)) == (2 if change == "member" else 1)
        assert await journal.latest_position("11") == (2 if change == "member" else 1)
        assert await session.scalar(select(OutboxMessageModel)) is None


async def test_store_rejects_stale_dependency_without_advancing_review(
    decision: FinishMemberReconciliationCommand,
    queue_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    key = replace(
        MEMBER,
        aggregate_type=AggregateType.MEMBER_RECONCILIATION,
        entity_id=str(decision.decision_id),
    )

    async with session.begin():
        review = await store.find_stream(key)
        assert review is not None
        original = await store.load(review)

    addition = MemberReconciliationEvidenceAddedDomainEvent(
        aggregate_id=review,
        aggregate_version=AggregateVersion(2),
        key=member_key,
        decision_id=decision.decision_id,
        evidence_id=uuid4(),
    )

    with pytest.raises(OptimisticLockException):
        async with session.begin():
            await store.save_batch(
                [StreamAppend(events=[addition], expected_version=AggregateVersion(1))],
                expected_versions={
                    MEMBER: AggregateVersion(1),
                    EVIDENCE: AggregateVersion(0),
                },
            )

    async with session.begin():
        assert await store.load(review) == original


async def test_reassessment_rolls_back_with_outbox_and_replays_once(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    handler = await queue_request.get(ReassessMemberReconciliationCommandHandler)
    outbox = await queue_request.get(Outbox)
    journal = await queue_request.get(MemberHistoryReader)
    convertor = await queue_request.get(DirectoryEventConvertor)
    reviews = select(AggregateStreamModel.aggregate_id).where(
        AggregateStreamModel.aggregate_type == AggregateType.MEMBER_RECONCILIATION.value
    )

    async with session.begin():
        member = await store.find_stream(MEMBER)
        assert member is not None
        (previous,) = await session.scalars(reviews)
        before = await store.load(member)
        (original_message,) = await session.scalars(select(OutboxMessageModel.event_id))

    async def interrupt(events: tuple[BaseIntegrationEvent, ...]) -> None:
        (event,) = events
        await outbox.add(event)
        assert await journal.latest_position("11") == 3
        assert len(list(await session.scalars(reviews))) == 2
        assert set(await session.scalars(select(OutboxMessageModel.event_id))) == {
            original_message,
            event.event_id,
        }
        raise RuntimeError("interrupt reassessment")

    with (
        patch.object(outbox, "add_many", side_effect=interrupt),
        pytest.raises(RuntimeError, match="interrupt reassessment"),
    ):
        async with session.begin():
            await handler.handle(reassessment)

    async with session.begin():
        assert await store.load(member) == before
        assert list(await session.scalars(reviews)) == [previous]
        assert list(await session.scalars(select(OutboxMessageModel.event_id))) == [
            original_message
        ]
        assert await journal.latest_position("11") == 2

    async with session.begin():
        await handler.handle(reassessment)

    async with session.begin():
        await handler.handle(reassessment)
        history = await store.load(member)
        fact, correction, revoked = history
        assert isinstance(fact, GuildMemberJoinedDomainEvent)
        assert isinstance(revoked, MemberFactTimeRevokedDomainEvent)
        assert revoked.time_event_id == correction.id
        restored = GuildMemberAggregate.rehydrate(history)
        assert restored.membership_id == fact.id
        assert restored.joined_at is None
        assert restored.opened_at == fact.observation.observed_at

        (linked,) = set(await session.scalars(reviews)) - {previous}
        (opened,) = await store.load(EntityIdValue(linked))
        assert isinstance(opened, MemberReassessmentOpenedDomainEvent)
        assert opened.reference.decision_id == reassessment.decision_id
        assert opened.reference.result_event_id == reassessment.result_event_id
        assert opened.reference.trigger_event_id == reassessment.trigger_event_id
        assert opened.id == revoked.observation.observation_id
        assert opened.proposal.expected_version == restored.current_version
        assert await journal.latest_position("11") == 3
        (revision,) = await journal.read_page("11", after=2, through=3, limit=1)
        assert revision.revision == 3
        assert revision.fact_id == fact.id
        assert revision.observed_at == fact.observation.observed_at
        assert revision.occurred_at is None
        assert not revision.retracted
        assert revision.supporting_observation_ids == (
            reassessment.result_event_id,
            opened.id,
        )
        assert set(await session.scalars(select(OutboxMessageModel.event_id))) == {
            original_message,
            revision.event_id,
        }
        await session.execute(select(OutboxMessageModel).with_for_update())
        published = await outbox.to_publish()
        assert convertor.to_outbox_event(revision) in published


async def test_concurrent_reassessment_creates_one_linked_review(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    handler = await queue_request.get(ReassessMemberReconciliationCommandHandler)
    retry = await queue_request.get(TransactionRetry)
    journal = await queue_request.get(MemberHistoryReader)
    committed = False

    async def execute() -> None:
        async with session.begin():
            await handler.handle(reassessment)

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        other = await request.get(ReassessMemberReconciliationCommandHandler)
        writer = await request.get(AsyncSession)

        async def commit_first(*args: object, **kwargs: object) -> object:
            nonlocal committed

            if not committed:
                async with writer.begin():
                    await other.handle(reassessment)

                committed = True

            return DEFAULT

        with patch.object(
            store, "save_batch", wraps=store.save_batch, side_effect=commit_first
        ):
            try:
                await retry.run(execute)
            except OptimisticLockException:
                await retry.run(execute)

    assert committed

    async with session.begin():
        member = await store.find_stream(MEMBER)
        assert member is not None
        _, _, revoked = await store.load(member)
        assert isinstance(revoked, MemberFactTimeRevokedDomainEvent)
        reviews = await session.scalars(
            select(AggregateStreamModel.current_version).where(
                AggregateStreamModel.aggregate_type
                == AggregateType.MEMBER_RECONCILIATION.value
            )
        )
        assert sorted(reviews) == [1, 2]
        assert await journal.latest_position("11") == 3
        revisions = await journal.read_page("11", after=1, through=3, limit=2)
        assert [row.revision for row in revisions] == [2, 3]
        assert set(await session.scalars(select(OutboxMessageModel.event_id))) == {
            row.event_id for row in revisions
        }


async def test_reassessment_retries_audit_projection_with_member_history(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    handler = await queue_request.get(ReassessMemberReconciliationCommandHandler)
    retry = await queue_request.get(TransactionRetry)
    journal = await queue_request.get(MemberHistoryReader)
    matches = select(MemberAuditEvidenceModel.fact_ids)

    async with session.begin():
        member = await store.find_stream(MEMBER)
        assert member is not None
        opening, correction = await store.load(member)
        assert isinstance(correction, MembershipCorrectedDomainEvent)

        departure = GuildMemberLeftDomainEvent(
            aggregate_id=member,
            aggregate_version=AggregateVersion(3),
            observation=observation(correction.observation.key, 2),
            membership_id=opening.id,
        )
        await store.save([departure], expected_version=AggregateVersion(2))

        audit = make_event(GuildMemberAuditObservedDomainEvent)
        assert isinstance(audit, GuildMemberAuditObservedDomainEvent)
        audit.aggregate_id = await store.get_or_create_stream(
            replace(
                MEMBER,
                aggregate_type=AggregateType.GUILD_MEMBER_AUDIT,
                entity_id=audit.entry.audit_entry_id,
            )
        )
        audit.aggregate_version = AggregateVersion(1)
        audit.entry = replace(
            audit.entry,
            action="kick",
            added_role_ids=(),
            audit_created_at=correction.occurred_at,
        )
        await store.save([audit], expected_version=AggregateVersion.initial())

    attempts = 0

    async def execute() -> None:
        nonlocal attempts

        async with session.begin():
            attempts += 1
            assert await session.scalar(matches) == [str(departure.id)]
            assert await journal.latest_position("11") == 3
            await handler.handle(reassessment)
            assert await session.scalar(matches) == []

            if attempts == 1:
                await session.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )

    await retry.run(execute)
    assert attempts == 2

    async with session.begin():
        assert await session.scalar(matches) == []
        assert await journal.latest_position("11") == 4
        assert (
            len(list(await session.scalars(select(OutboxMessageModel.event_id)))) == 2
        )
        restored = GuildMemberAggregate.rehydrate(await store.load(member))
        assert restored.membership_id is None


@pytest.mark.parametrize("delayed", [False, True])
async def test_dependency_index_finds_loss_of_later_independent_evidence(
    delayed: bool,
    decision: FinishMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    finish = await queue_request.get(FinishMemberReconciliationCommandHandler)
    processor = await queue_request.get(MemberReassessmentProcessor)
    reader = await queue_request.get(MemberReconciliationDependencyReader)
    journal = await queue_request.get(MemberHistoryReader)

    async with session.begin():
        await finish.handle(decision)

    async with session.begin():
        member = await store.find_stream(MEMBER)
        evidence = await store.find_stream(EVIDENCE)
        assert member is not None and evidence is not None
        opening, correction = await store.load(member)
        assert isinstance(correction, MembershipCorrectedDomainEvent)
        (original,) = await store.load(evidence)
        assert isinstance(original, MemberJoinTimeObservedDomainEvent)
        key = original.key
        later = replace(observation(key, 3), source=Source.RECONCILIATION)
        aggregate = GuildMemberAggregate.rehydrate([opening, correction])

        for event in MemberEventFactory.role_changes(
            aggregate, later, opening.id, roles("33")
        ):
            aggregate.observe(event)

        await store.save(
            aggregate.pull_events(), expected_version=aggregate.loaded_version
        )
        confirmation = MemberJoinTimeObservedDomainEvent(
            aggregate_id=evidence,
            aggregate_version=AggregateVersion(2),
            key=key,
            evidence=MemberJoinEvidence(
                observation=later, joined_at=correction.occurred_at
            ),
        )
        await store.save([confirmation], expected_version=AggregateVersion(1))

    for version, source in enumerate((original, confirmation), 3):
        trigger = MemberEvidenceInvalidatedDomainEvent(
            aggregate_id=evidence,
            aggregate_version=AggregateVersion(version),
            key=key,
            observation_id=source.evidence.observation.observation_id,
            reason="withdrawn",
        )
        async with session.begin():
            await store.save([trigger], expected_version=AggregateVersion(version - 1))

        async with session.begin():
            (candidate,) = await reader.candidates(trigger)
            assert candidate.decision_id == decision.decision_id
            assert candidate.result_event_id == correction.observation.observation_id
            job = await session.get(
                MemberReassessmentJobModel, (candidate.result_event_id, trigger.id)
            )
            assert job is not None
            assert job.status is ReassessmentJobStatus.PENDING
            assert job.attempts == 0

        if delayed and version == 3:
            continue

        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED

        if delayed:
            assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED

        async with session.begin():
            restored = GuildMemberAggregate.rehydrate(await store.load(member))
            assert restored.membership_id == opening.id
            assert restored.roles == roles("33")
            assert restored.joined_at == (
                correction.occurred_at if version == 3 else None
            )
            assert await journal.latest_position("11") == version

    async with session.begin():
        linked = await session.scalar(
            select(DomainEventModel.aggregate_id).where(
                DomainEventModel.event_type
                == MemberReassessmentOpenedDomainEvent.event_name
            )
        )
        assert linked is not None
        events = await store.load(EntityIdValue(linked))
        assert len(events) == (2 if delayed else 1)

        if delayed:
            assert isinstance(events[1], MemberReassessmentTriggeredDomainEvent)
            review = MemberReconciliationAggregate.rehydrate(events)
            assert review.trigger_ids == frozenset(
                await session.scalars(
                    select(MemberReassessmentJobModel.trigger_event_id)
                )
            )
            assert len(list(await session.scalars(select(OutboxMessageModel)))) == 2


@pytest.mark.migrated_queue
async def test_dependencies_rebuild_from_existing_decision_and_filter_scope(
    reassessment: ReassessMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(MemberReconciliationDependencyReader)
    projection = await queue_request.get(MemberReconciliationProjection)
    journal = await queue_request.get(MemberHistoryReader)
    expected = [
        ReconciliationCandidate(
            decision_id=reassessment.decision_id,
            result_event_id=reassessment.result_event_id,
        )
    ]

    async with session.begin():
        evidence = await store.find_stream(EVIDENCE)
        member = await store.find_stream(MEMBER)
        assert evidence is not None and member is not None
        _, trigger = await store.load(evidence)
        assert isinstance(trigger, MemberEvidenceInvalidatedDomainEvent)
        key = trigger.key
        history = await store.load(member)
        opening, correction = history
        assert isinstance(correction, MembershipCorrectedDomainEvent)
        assert await reader.candidates(trigger) == expected
        messages = list(await session.scalars(select(OutboxMessageModel.event_id)))
        await session.execute(
            text(
                "UPDATE domain_events SET payload = payload - 'member_version' WHERE event_id = :result"
            ),
            {"result": reassessment.result_event_id},
        )

    config = Config("alembic.ini")
    await asyncio.to_thread(command.downgrade, config, "0014")
    await asyncio.to_thread(command.upgrade, config, "head")

    async with session.begin():
        assert await reader.candidates(trigger) == expected
        row = await session.get(
            MemberReconciliationDependencyModel, reassessment.result_event_id
        )
        assert row is not None and row.time_event_id == correction.id
        assert (
            await session.get(
                MemberReassessmentJobModel, (reassessment.result_event_id, trigger.id)
            )
            is not None
        )
        assert row.membership_id == opening.id

        await session.execute(delete(MemberReconciliationDependencyModel))
        assert await reader.candidates(trigger) == []

        for _ in range(2):
            await projection.rebuild(key, store)
            assert await reader.candidates(trigger) == expected

        role = MemberRoleRetractedDomainEvent(
            aggregate_id=member,
            membership_id=opening.id,
            fact_id=uuid4(),
            observation=observation(key, 3),
            revision=2,
        )
        assert await reader.candidates(role) == expected
        assert await reader.candidates(replace(role, membership_id=uuid4())) == []

        for other in (
            replace(key, user_id=UserDiscordIdValue("23")),
            replace(key, guild_id=GuildDiscordIdValue("12")),
        ):
            assert await reader.candidates(replace(trigger, key=other)) == []

        assert await store.load(member) == history
        assert await journal.latest_position("11") == 2
        assert (
            list(await session.scalars(select(OutboxMessageModel.event_id))) == messages
        )


async def test_repeated_enqueue_preserves_job_state_and_survives_projection_rebuild(
    queue_request: AsyncContainer,
    reassessment: ReassessMemberReconciliationCommand,
) -> None:
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    queue = await queue_request.get(MemberReassessmentQueue)
    projection = await queue_request.get(MemberReconciliationProjection)

    async with session.begin():
        evidence = await store.find_stream(EVIDENCE)
        assert evidence is not None
        _, trigger = await store.load(evidence)
        assert isinstance(trigger, MemberEvidenceInvalidatedDomainEvent)

        (job,) = await session.scalars(select(MemberReassessmentJobModel))
        assert job.result_event_id == reassessment.result_event_id
        assert job.trigger_event_id == trigger.id
        job.status = ReassessmentJobStatus.MANUAL
        job.attempts = 3
        job.last_error_code = "unknown_supports"
        scheduled = job.next_attempt_at + timedelta(minutes=5)
        job.next_attempt_at = scheduled

    async with session.begin():
        await projection.rebuild(trigger.key, store)
        await queue.enqueue([trigger, trigger])

    async with session.begin():
        session.expire_all()
        (stored,) = await session.scalars(select(MemberReassessmentJobModel))
        assert stored.status is ReassessmentJobStatus.MANUAL
        assert stored.attempts == 3
        assert stored.last_error_code == "unknown_supports"
        assert stored.next_attempt_at == scheduled


@pytest.mark.migrated_queue
async def test_retraction_jobs_rollback_and_only_match_the_original_period(
    decision: FinishMemberReconciliationCommand,
    queue_request: AsyncContainer,
) -> None:
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    finish = await queue_request.get(FinishMemberReconciliationCommandHandler)

    async with session.begin():
        await finish.handle(decision)

    async with session.begin():
        stream = await store.find_stream(MEMBER)
        assert stream is not None
        opening, correction = await store.load(stream)
        assert isinstance(correction, MembershipCorrectedDomainEvent)
        key = correction.observation.key
        member = GuildMemberAggregate.rehydrate([opening, correction])

        for event in MemberEventFactory.role_changes(
            member, observation(key, 3), opening.id, roles("33")
        ):
            member.observe(event)

        for event in MemberEventFactory.departure(
            member, observation(key, 4), opening.id
        ):
            member.observe(event)

        for event in MemberEventFactory.from_observation(
            member, observation(key, 5), joined=True
        ):
            member.observe(event)

        second = member.membership_id
        assert second is not None

        for event in MemberEventFactory.departure(member, observation(key, 6), second):
            member.observe(event)

        await store.save(member.pull_events(), expected_version=member.loaded_version)

    async with session.begin():
        history = await store.load(stream)
        member = GuildMemberAggregate.rehydrate(history)

        for position, period in enumerate((opening.id, second), 7):
            changes = MemberRevisionFactory.retraction(
                history,
                period,
                replace(observation(key, position), source=Source.RECONCILIATION),
            )
            for change in changes:
                member.observe(change)

        revisions = member.pull_events()
        expected = {
            event.id
            for event in revisions
            if isinstance(
                event, (MemberRoleRetractedDomainEvent, MembershipRetractedDomainEvent)
            )
            and event.membership_id == opening.id
        }
        assert len(expected) == 4

    jobs = select(MemberReassessmentJobModel.trigger_event_id).where(
        MemberReassessmentJobModel.result_event_id
        == correction.observation.observation_id
    )
    with pytest.raises(RuntimeError, match="interrupt queue"):
        async with session.begin():
            await store.save(revisions, expected_version=member.loaded_version)
            assert set(await session.scalars(jobs)) == expected
            raise RuntimeError("interrupt queue")

    async with session.begin():
        assert await session.scalar(select(MemberReassessmentJobModel)) is None
        assert await store.load(stream) == history
        await store.save(revisions, expected_version=member.loaded_version)

    async with session.begin():
        assert set(await session.scalars(jobs)) == expected

    config = Config("alembic.ini")
    await asyncio.to_thread(command.downgrade, config, "0015")
    await asyncio.to_thread(command.upgrade, config, "head")

    async with session.begin():
        assert set(await session.scalars(jobs)) == expected


@pytest.mark.migrated_queue
async def test_job_migration_skips_trigger_already_linked_to_review(
    queue_request: AsyncContainer,
    reassessment: ReassessMemberReconciliationCommand,
) -> None:
    session = await queue_request.get(AsyncSession)
    handler = await queue_request.get(ReassessMemberReconciliationCommandHandler)

    async with session.begin():
        await handler.handle(reassessment)

    config = Config("alembic.ini")
    await asyncio.to_thread(command.downgrade, config, "0015")
    await asyncio.to_thread(command.upgrade, config, "head")

    async with session.begin():
        assert await session.scalar(select(MemberReassessmentJobModel)) is None
