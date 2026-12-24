from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from uuid import UUID


class QuarantineStatus(StrEnum):
    WAITING = "waiting"
    MANUAL = "manual"
    ADMITTED = "admitted"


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


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineEntry:
    id: UUID
    record: KafkaRecord
    error_code: str
    status: QuarantineStatus
    attempts: int
    version: int
    next_attempt_at: datetime | None
    admitted_event_id: UUID | None
