from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from src.domain.event.base import DomainEvent
from src.domain.event_store.exception import EventNotRegisteredException
from src.domain.validators.stream_key import validate_stream_key
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.base import CompositeValueObject
from src.domain.values.entity import EntityIdValue

MEMBER_HISTORY = "member-history"


class DomainEventTypeMap:
    def __init__(self) -> None:
        self._map: dict[tuple[str, int], type[DomainEvent]] = {}

    def register(
        self,
        event_name: str,
        version: int,
        event_class: type[DomainEvent],
    ) -> None:
        key: tuple[str, int] = (event_name, version)

        self._map[key] = event_class

    def get(
        self,
        event_type: str,
        version: int,
    ) -> type[DomainEvent]:
        ev_type: type[DomainEvent] | None = self._map.get((event_type, version), None)

        if ev_type:
            return ev_type

        raise EventNotRegisteredException(
            event_name=event_type,
            version=version,
        )

    def __contains__(
        self,
        item: tuple[str, int],
    ) -> bool:
        return item in self._map

    def __repr__(self) -> str:
        return f"EventTypeMap({self._map})"


class AggregateType(StrEnum):
    DISCORD_PROFILE = "DiscordProfile"
    GUILD_MEMBER = "GuildMember"
    MEMBER_EVIDENCE = "MemberEvidence"
    MEMBER_RECONCILIATION = "MemberReconciliation"
    GUILD_DIRECTORY_SYNC = "GuildDirectorySync"
    GUILD_MEMBER_AUDIT = "GuildMemberAudit"
    GUILD_ROLE = "GuildRole"
    GUILD_HISTORY_COVERAGE = "GuildHistoryCoverage"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class StreamKey(CompositeValueObject):
    aggregate_type: AggregateType
    guild_id: str | None = None
    entity_id: str

    def __post_init__(self) -> None:
        validate_stream_key(self)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class StreamOpenResult:
    aggregate_id: EntityIdValue
    created: bool


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class StreamAppend:
    events: list[DomainEvent]
    expected_version: AggregateVersion


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SequenceEntry:
    id: UUID
    sequence_name: str
    sequence_key: str
    position: int
    recorded_at: datetime
    event: DomainEvent


class EventStore(ABC):
    @abstractmethod
    async def find_stream(self, key: StreamKey) -> EntityIdValue | None:
        raise NotImplementedError()

    @abstractmethod
    async def open_stream(self, key: StreamKey) -> StreamOpenResult:
        raise NotImplementedError()

    async def get_or_create_stream(self, key: StreamKey) -> EntityIdValue:
        stream = await self.open_stream(key)
        return stream.aggregate_id

    @abstractmethod
    async def has_observation(
        self,
        aggregate_id: EntityIdValue,
        observation_id: UUID,
    ) -> bool:
        raise NotImplementedError()

    @abstractmethod
    async def save(
        self,
        events: list[DomainEvent],
        *,
        expected_version: AggregateVersion,
        observation_id: UUID | None = None,
    ) -> list[SequenceEntry]:
        raise NotImplementedError()

    @abstractmethod
    async def save_batch(
        self,
        streams: list[StreamAppend],
        *,
        expected_versions: Mapping[StreamKey, AggregateVersion] | None = None,
        observation_id: UUID | None = None,
    ) -> list[SequenceEntry]:
        raise NotImplementedError()

    @abstractmethod
    async def load(
        self,
        aggregate_id: EntityIdValue,
        *,
        through_version: AggregateVersion | None = None,
    ) -> list[DomainEvent]:
        raise NotImplementedError()

    @abstractmethod
    async def load_many(
        self,
        aggregate_ids: list[EntityIdValue],
    ) -> dict[EntityIdValue, list[DomainEvent]]:
        raise NotImplementedError()

    @abstractmethod
    async def get_current_agg_version(
        self,
        aggregate_id: EntityIdValue,
    ) -> AggregateVersion:
        raise NotImplementedError()
