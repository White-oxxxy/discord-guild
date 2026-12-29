from collections.abc import Sequence
from dataclasses import dataclass
from typing import override

from src.domain.event_store.base import SequenceEntry
from src.infra.adapters.event_store.observer import SequenceAppendObserver
from src.infra.projections.control.checkpoints import ProjectionCheckpoints
from src.infra.projections.control.targets import ProjectionTargets
from src.infra.projections.control.types import MEMBER_HISTORY_GROUP


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MemberHistoryTargetWriter(SequenceAppendObserver):
    _checkpoints: ProjectionCheckpoints
    _targets: ProjectionTargets

    @override
    async def appended(self, entries: Sequence[SequenceEntry]) -> None:
        group = MEMBER_HISTORY_GROUP
        fresh: set[str] = set()
        positions: dict[str, int] = {}

        for entry in entries:
            if entry.sequence_name != group.sequence_name:
                continue

            key = entry.sequence_key

            if entry.position == 1:
                fresh.add(key)

            positions[key] = max(positions.get(key, 0), entry.position)

        if fresh:
            await self._checkpoints.initialize_many(group, sorted(fresh))

        if positions:
            await self._targets.mark_many(group, positions)
