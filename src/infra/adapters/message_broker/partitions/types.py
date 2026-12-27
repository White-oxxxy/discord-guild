from collections.abc import Awaitable, Callable
from dataclasses import dataclass

type PartitionKey = tuple[str, int]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaPosition:
    committed: int | None
    earliest: int
    end: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaGrant:
    offset: int
    epoch: int


type AcquirePartitions = Callable[
    [int, str, tuple[PartitionKey, ...]], Awaitable[dict[PartitionKey, KafkaGrant]]
]
