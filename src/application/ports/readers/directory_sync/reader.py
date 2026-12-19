from abc import abstractmethod
from dataclasses import dataclass

from src.application.ports.readers.base import Reader
from src.domain.values.directory_sync.base import DirectorySyncObservation


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DirectorySyncItems:
    processed_count: int
    conflict: bool


class DirectorySyncReader(Reader):
    @abstractmethod
    async def completed(self, guild_id: str, first: int, through: int) -> list[str]: ...

    @abstractmethod
    async def member_count(
        self, start: DirectorySyncObservation, finish: DirectorySyncObservation
    ) -> int | None: ...

    @abstractmethod
    async def items(
        self,
        start: DirectorySyncObservation,
        finish: DirectorySyncObservation,
    ) -> DirectorySyncItems: ...
