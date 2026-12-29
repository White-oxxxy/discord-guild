from abc import ABC, abstractmethod
from collections.abc import Sequence

from src.domain.event_store.base import SequenceEntry


class SequenceAppendObserver(ABC):
    @abstractmethod
    async def appended(self, entries: Sequence[SequenceEntry]) -> None: ...
