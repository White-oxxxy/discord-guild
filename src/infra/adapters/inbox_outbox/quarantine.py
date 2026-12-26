from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from uuid import UUID


class QuarantineStatus(StrEnum):
    WAITING = "waiting"
    MANUAL = "manual"
    ADMITTED = "admitted"


class BarrierReleaseOutcome(StrEnum):
    RELEASED = "released"
    ABSENT = "absent"
    UNCONFIRMED = "unconfirmed"


class BarrierScope(StrEnum):
    GUILD = "guild"
    PARTITION = "partition"
    STREAM = "stream"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaRecord:
    cluster_id: str
    topic_id: str
    topic: str
    consumer_group: str
    partition: int
    offset: int
    key: bytes | None = field(repr=False)
    headers: bytes = field(repr=False)
    payload: bytes | None = field(repr=False)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProcessingBarrier:
    scope: BarrierScope
    guild_id: str | None = None
    first_blocked_position: int | None = None
    awaiting_route: bool = False


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineDecision:
    id: UUID
    status: QuarantineStatus
    version: int
    admitted_event_id: UUID | None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineEntry(QuarantineDecision):
    record: KafkaRecord
    error_code: str
    attempts: int
    next_attempt_at: datetime | None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineSource:
    cluster_id: str
    consumer_group: str
    topics: tuple[tuple[str, str], ...]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineCursor:
    next_attempt_at: datetime
    id: UUID
    through: datetime


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineCandidate:
    entry: QuarantineEntry
    cursor: QuarantineCursor


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BarrierCursor:
    after: UUID
    through: UUID


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildBarrierCandidate:
    guild_id: str
    command_id: UUID
    decision: QuarantineDecision


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CoverageBarrierCandidate:
    barrier_id: UUID
    command_id: UUID
    decision: QuarantineDecision


type BarrierCandidate = GuildBarrierCandidate | CoverageBarrierCandidate


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BarrierPage:
    candidates: tuple[BarrierCandidate, ...]
    cursor: BarrierCursor | None
