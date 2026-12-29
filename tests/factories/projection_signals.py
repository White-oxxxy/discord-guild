from collections.abc import Iterable
from dataclasses import dataclass, field


@dataclass(
    slots=True,
    kw_only=True,
)
class ProjectionSignalPlan:
    partitions: int
    limit: int
    cursor: int = field(default=0, init=False)
    pending: set[str] = field(default_factory=set, init=False)

    def committed(self, guilds: Iterable[str]) -> None:
        capacity = min(self.limit, self.partitions)
        assert capacity > 0

        if len(self.pending) == capacity:
            return

        for guild in guilds:
            self.pending.add(guild)
            if len(self.pending) == capacity:
                break

    def take(self) -> tuple[int, ...]:
        count = len(self.pending)
        self.pending.clear()

        return self._rotate(count)

    def heartbeat(self) -> tuple[int, ...]:
        return self._rotate(1)

    def _rotate(self, count: int) -> tuple[int, ...]:
        assert self.partitions > 0
        targets = tuple(
            (self.cursor + offset) % self.partitions for offset in range(count)
        )
        self.cursor = (self.cursor + count) % self.partitions

        return targets


def preferred_order(
    keys: list[str], slot: int, width: int, *, bounded: bool = False
) -> list[str]:
    assert 0 <= slot < width
    start = len(keys) * slot // width

    if bounded:
        stop = max(start + 1, len(keys) * (slot + 1) // width)
        return keys[start:stop]

    return keys[start:] + keys[:start]
