from dataclasses import dataclass

from src.domain.event_store.base import MEMBER_HISTORY


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProjectionGroup:
    projection_group: str
    generation: int
    sequence_name: str


MEMBER_HISTORY_GROUP = ProjectionGroup(
    projection_group=MEMBER_HISTORY,
    generation=1,
    sequence_name=MEMBER_HISTORY,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProjectionCheckpoint:
    group: ProjectionGroup
    sequence_key: str
    applied_position: int
    target_position: int | None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProjectionSignalSlot:
    partition: int
    slot: int
    width: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProjectionRecoveryCursor:
    group: ProjectionGroup
    after: str
    through: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ProjectionRecoveryPage:
    cursor: ProjectionRecoveryCursor | None
    scanned: int
    initialized: int
    restored: int
    missing_checkpoints: tuple[str, ...]
    ahead_of_source: tuple[str, ...]
