import asyncio
import sys
from builtins import anext
from dataclasses import replace
from pathlib import Path

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.member_evidence import MemberJoinTimeObservedDomainEvent
from src.domain.event_store.base import EventStore
from src.infra.adapters.event_store.processor import MemberReassessmentProcessor
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.member_reassessment import (
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)
from tests.factories.observations import member_update
from tests.fixtures.kafka import configure_processes
from tests.fixtures.member_reassessment import process_ready_job


async def test_commands_publish_after_evidence_commit(
    queue_request: AsyncContainer,
    late_confirmation: MemberJoinTimeObservedDomainEvent,
    member_observed: GuildMemberObservedIntegrationEvent,
    config_path: Path,
    signal_settings: TaskiqKafkaSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure_processes(config_path, signal_settings, monkeypatch, 5)

    with config_path.open("a") as config:
        config.write("[sender]\ninterval_ms = 10\nshutdown_timeout_seconds = 2\n")

    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    inbox = await queue_request.get(Inbox)
    loss = await queue_request.get(MemberReassessmentProcessor)

    for _ in range(2):
        assert await process_ready_job(loss) is ReassessmentJobStatus.COMPLETED

    evidence = late_confirmation.evidence
    observation = evidence.observation
    event = replace(
        member_update(member_observed),
        aggregate_id=str(observation.observation_id),
        observation_id=observation.observation_id,
        stream_position=observation.position,
        observed_at=observation.observed_at,
        accurate_at=observation.observed_at,
        joined_at=evidence.joined_at,
    )

    async with session.begin():
        await inbox.add(event, subscription=InboxSubscription.COMMAND)

    worker = TaskiqKafkaBrokerFactory(
        _settings=replace(signal_settings, auto_offset_reset="earliest")
    ).create()
    worker.is_worker_process = True

    try:
        await worker.startup()
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "src.bootstrap.commands"
        )

        try:
            async with asyncio.timeout(20):
                message = worker.formatter.loads(await anext(worker.listen()))
                assert message.task_name == "guild.reevaluation"
                assert (
                    message.labels["kafka_topic"] == signal_settings.reevaluation_topic
                )

                async with session.begin():
                    history = await store.load(late_confirmation.aggregate_id)
                    recorded = next(
                        item
                        for item in history
                        if isinstance(item, MemberJoinTimeObservedDomainEvent)
                        and item.evidence.observation.observation_id
                        == event.observation_id
                    )
                    assert recorded.evidence.joined_at == event.joined_at
                    assert (
                        await session.scalar(
                            select(MemberReevaluationJobModel).where(
                                MemberReevaluationJobModel.trigger_event_id
                                == recorded.id
                            )
                        )
                        is not None
                    )

                while True:
                    async with session.begin():
                        statuses = list(
                            await session.scalars(select(InboxDeliveryModel.status))
                        )

                    if statuses == [MessageStatus.PROCESSED] * 2:
                        break

                    assert MessageStatus.FAILED not in statuses
                    await asyncio.sleep(0.05)
        finally:
            if process.returncode is None:
                process.terminate()

            try:
                await asyncio.wait_for(process.wait(), 10)
            except TimeoutError:
                process.kill()
                await process.wait()
                raise

        assert process.returncode == 0
    finally:
        await worker.shutdown()
