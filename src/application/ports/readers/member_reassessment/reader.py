from abc import abstractmethod
from uuid import UUID

from src.application.ports.readers.base import Reader
from src.domain.values.entity import EntityIdValue


class MemberReassessmentReader(Reader):
    @abstractmethod
    async def find_opening(self, event_id: UUID) -> EntityIdValue | None: ...
