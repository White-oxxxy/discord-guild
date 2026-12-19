from abc import ABC, abstractmethod
from copy import copy
from dataclasses import dataclass, field
from typing import Self
from uuid import UUID

from src.domain.aggregates.exception import (
    DifferentAggregatesEventsInStreamException,
    EventsVersionArentConsecutiveException,
    InvalidFisrtEventVersionException,
    RehydrateFromEmptyStreamException,
)
from src.domain.entities.base import TimestampEntity
from src.domain.event.base import DomainEvent
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue


@dataclass(
    slots=True,
    kw_only=True,
)
class Aggregate(
    TimestampEntity,
    ABC,
):
    _loaded_version: AggregateVersion = field(default=AggregateVersion(0))
    _version: AggregateVersion = field(default=AggregateVersion(0))
    _events: list[DomainEvent] = field(default_factory=list)

    def register_event(
        self,
        event: DomainEvent,
    ) -> None:
        self._events.append(event)

    def pull_events(self) -> list[DomainEvent]:
        pulled_events: list[DomainEvent] = copy(self._events)

        self._events.clear()

        return pulled_events

    @classmethod
    def rehydrate(
        cls,
        events: list[DomainEvent],
    ) -> Self:
        if not events:
            raise RehydrateFromEmptyStreamException()

        history = sorted(events, key=lambda event: event.aggregate_version)
        first = history[0]
        first_version = first.aggregate_version.value

        if first_version not in (0, 1):
            raise InvalidFisrtEventVersionException()

        aggregate = cls(id=first.aggregate_id)
        aggregate._created_at = first.created_at

        for offset, event in enumerate(history):
            if event.aggregate_id != first.aggregate_id:
                raise DifferentAggregatesEventsInStreamException()

            if event.aggregate_version.value != first_version + offset:
                raise EventsVersionArentConsecutiveException()

            aggregate._when(event)
            aggregate._version = event.aggregate_version

            if offset:
                aggregate._updated_at = event.created_at

        aggregate._loaded_version = aggregate._version

        return aggregate

    def _check_stream(self, event: DomainEvent) -> None:
        if event.aggregate_id != self.id:
            raise DifferentAggregatesEventsInStreamException()

    def _apply(
        self,
        event: DomainEvent,
    ) -> None:
        self._check_stream(event)

        next_version = self._version.bump()
        self._when(event)

        event.aggregate_version = next_version
        self.register_event(event)
        self._version = next_version

        if (
            self._loaded_version.value == 0
            and len(self._events) == 1
            and self._version.value == 1
            and self._updated_at is None
        ):
            self._created_at = min(self._created_at, event.created_at)
            return
        self._updated_at = event.created_at

    @abstractmethod
    def _when(
        self,
        event: DomainEvent,
    ) -> None: ...

    def _set_id(
        self,
        new_id: UUID,
    ) -> None:
        _id = EntityIdValue(new_id)
        self.id = _id

    def _set_version(
        self,
        version: int,
    ) -> None:
        _version = AggregateVersion(version)
        self._version = _version

    def _bump_version(self) -> None:
        new_version = AggregateVersion(self._version.value + 1)
        self._version = new_version

    @property
    def loaded_version(self) -> AggregateVersion:
        return self._loaded_version

    @property
    def current_version(self) -> AggregateVersion:
        return self._version
