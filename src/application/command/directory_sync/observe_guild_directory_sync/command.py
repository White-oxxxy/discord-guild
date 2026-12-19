from dataclasses import dataclass, field
from typing import Literal
from uuid import UUID

from src.application.command.observation import ObservationCommand
from src.domain.values.directory_sync.base import DirectoryScope


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObserveGuildDirectorySyncCommand(ObservationCommand):
    sync_id: UUID = field()
    scope: DirectoryScope
    status: Literal["started", "completed", "failed"]
    item_count: int | None = None
    failure_code: str | None = field(default=None, repr=False)
