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
