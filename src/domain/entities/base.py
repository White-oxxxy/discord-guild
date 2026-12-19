from abc import ABC
from dataclasses import (
    dataclass,
    field,
)
from datetime import (
    UTC,
    datetime,
)

from src.domain.values.entity import EntityIdValue


@dataclass(
    kw_only=True,
    slots=True,
    init=False,
    eq=False,
)
class Entity[TId: EntityIdValue](ABC):
    id: TId = field(repr=False)

    @property
    def get_id(self) -> TId:
        return self.id

    def __hash__(self) -> int:
        return hash(self.id.value)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Entity):
            return NotImplemented

        return self.id == other.id


@dataclass(
    kw_only=True,
    slots=True,
    init=False,
    eq=False,
)
class TimestampEntity(
    Entity[EntityIdValue],
    ABC,
):
    _created_at: datetime = field(default_factory=lambda: datetime.now(UTC), init=False)
    _updated_at: datetime | None = field(default=None, init=False)

    @property
    def get_created_time(self) -> datetime:
        return self._created_at

    @property
    def get_updated_time(self) -> datetime | None:
        return self._updated_at

    def _touch(self) -> None:
        self._updated_at = datetime.now(tz=UTC)
