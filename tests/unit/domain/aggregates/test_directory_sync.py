from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest

from src.domain.aggregates.directory_sync.base import GuildDirectorySyncAggregate
from src.domain.aggregates.directory_sync.exception import (
    DirectorySyncObservationConflictException,
    InvalidDirectorySyncEventException,
)
from src.domain.event.directory_sync import (
    GuildDirectorySyncCompletedDomainEvent,
    GuildDirectorySyncStartedDomainEvent,
)
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.guild import GuildDiscordIdValue
from tests.factories.events import make_event


def test_rehydrate_late_start_preserves_original_boundaries() -> None:
    finish = make_event(GuildDirectorySyncCompletedDomainEvent)
    assert isinstance(finish, GuildDirectorySyncCompletedDomainEvent)
    finish.observation = replace(finish.observation, stream_position=2**64 - 1)
    start = GuildDirectorySyncStartedDomainEvent(
        aggregate_id=finish.aggregate_id,
        observation=replace(
            finish.observation, observation_id=uuid4(), stream_position=1
        ),
    )
    run = GuildDirectorySyncAggregate(id=finish.aggregate_id)

    run.observe(finish)
    run.observe(start)
    restored = GuildDirectorySyncAggregate.rehydrate(run.pull_events())
    restored.observe(
        replace(start, observation=replace(start.observation, observation_id=uuid4()))
    )

    assert restored.start is start
    assert restored.finish is finish
    assert restored.current_version == restored.loaded_version == AggregateVersion(2)
    assert restored.pull_events() == []


def test_sync_boundaries_checked_on_acceptance_and_replay() -> None:
    start = make_event(GuildDirectorySyncStartedDomainEvent)
    assert isinstance(start, GuildDirectorySyncStartedDomainEvent)
    run = GuildDirectorySyncAggregate(id=start.aggregate_id)
    run.observe(start)
    observation = replace(start.observation, observation_id=uuid4(), stream_position=2)

    for invalid in (
        replace(observation, sync_id=uuid4()),
        replace(observation, scope="roles"),
        replace(observation, observation_id=start.observation.observation_id),
        replace(observation, guild_id=GuildDiscordIdValue("12")),
        replace(
            observation,
            observed_at=start.observation.observed_at - timedelta(seconds=1),
        ),
        replace(observation, stream_position=start.observation.stream_position),
    ):
        finish = GuildDirectorySyncCompletedDomainEvent(
            aggregate_id=start.aggregate_id,
            observation=invalid,
            item_count=0,
            aggregate_version=AggregateVersion(2),
        )

        with pytest.raises(DirectorySyncObservationConflictException):
            run.observe(finish)

        with pytest.raises(DirectorySyncObservationConflictException):
            GuildDirectorySyncAggregate.rehydrate([start, finish])

    assert run.finish is None
    assert run.pull_events() == [start]

    with pytest.raises(InvalidDirectorySyncEventException):
        GuildDirectorySyncAggregate.rehydrate(
            [start, replace(start, aggregate_version=AggregateVersion(2))]
        )
