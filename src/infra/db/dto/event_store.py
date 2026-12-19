from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

type StreamKeyParts = tuple[str] | tuple[str, str]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class AggregateStreamDTO:
    aggregate_id: UUID
    aggregate_type: str
    stream_key: StreamKeyParts
    current_version: int
    created_at: datetime
    updated_at: datetime
