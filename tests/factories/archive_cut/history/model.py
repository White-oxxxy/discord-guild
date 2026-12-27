from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from uuid import UUID

MAX_PINS = 32


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SnapshotRef:
    version_id: str
    digest: str
    cut: Decimal
    written_at: datetime


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SnapshotPin:
    id: UUID
    target: SnapshotRef
    expires_at: datetime | None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class PinRequest:
    revision: UUID
    pin: SnapshotPin


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class HistoryRetention:
    revision: UUID
    lifetime: timedelta
    before: datetime | None
    protected: tuple[SnapshotRef, ...] = ()
    pins: tuple[SnapshotPin, ...] = ()
