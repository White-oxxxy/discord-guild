from dataclasses import dataclass, field
from typing import override

from src.domain.aggregates.directory_sync.exception import (
    DirectorySyncObservationConflictException,
    InvalidDirectorySyncEventException,
)
from src.domain.aggregates.history.base import HistoryAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.directory_sync import (
    GuildDirectorySyncCompletedDomainEvent,
    GuildDirectorySyncDomainEvent,
    GuildDirectorySyncFailedDomainEvent,
    GuildDirectorySyncStartedDomainEvent,
)
from src.domain.policies.directory_sync import same_boundary
from src.domain.validators.directory_sync import validate_boundaries

type DirectorySyncFinish = (
    GuildDirectorySyncCompletedDomainEvent | GuildDirectorySyncFailedDomainEvent
)


@dataclass(
    kw_only=True,
    slots=True,
)
class GuildDirectorySyncAggregate(HistoryAggregate):
    stream_name = "guild-directory-sync"

    start: GuildDirectorySyncStartedDomainEvent | None = field(default=None, init=False)
    finish: DirectorySyncFinish | None = field(default=None, init=False)

    def observe(self, event: GuildDirectorySyncDomainEvent) -> None:
        previous = (
            self.start
            if isinstance(event, GuildDirectorySyncStartedDomainEvent)
            else self.finish
        )

        if previous is not None:
            self._check_stream(event)

            if not same_boundary(previous, event):
                raise DirectorySyncObservationConflictException()

            return

        self._apply(event)

    @override
    def _when(self, event: DomainEvent) -> None:
        self._check_stream(event)

        match event:
            case GuildDirectorySyncStartedDomainEvent():
                if self.start is not None:
                    raise InvalidDirectorySyncEventException()

                if self.finish is not None:
                    validate_boundaries(event.observation, self.finish.observation)

                self.start = event

            case (
                GuildDirectorySyncCompletedDomainEvent()
                | GuildDirectorySyncFailedDomainEvent()
            ):
                if self.finish is not None:
                    raise InvalidDirectorySyncEventException()

                if self.start is not None:
                    validate_boundaries(self.start.observation, event.observation)

                self.finish = event

            case _:
                raise InvalidDirectorySyncEventException()
