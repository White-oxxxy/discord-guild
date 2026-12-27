from dataclasses import dataclass, replace
from math import isfinite

from tests.factories.inventory_checkpoint import Checkpoint, InvalidCheckpoint


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class FailoverSettings:
    renew_interval: float = 10
    poll_interval: float = 10
    silence_timeout: float = 30
    jitter: float = 1


def validate_settings(settings: FailoverSettings) -> None:
    for value in (
        settings.renew_interval,
        settings.poll_interval,
        settings.silence_timeout,
        settings.jitter,
    ):
        if type(value) not in (int, float) or not isfinite(value):
            raise InvalidCheckpoint("Invalid failover interval")

    if min(settings.renew_interval, settings.poll_interval) <= 0:
        raise InvalidCheckpoint("Expected positive failover intervals")

    if settings.silence_timeout <= 2 * max(
        settings.renew_interval, settings.poll_interval
    ):
        raise InvalidCheckpoint("Insufficient time to observe the inventory writer")

    if not 0 <= settings.jitter < settings.poll_interval:
        raise InvalidCheckpoint("Invalid failover jitter")


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Observation:
    pointer: Checkpoint
    since: float
    checked_at: float


def observe(
    previous: Observation | None,
    pointer: Checkpoint,
    now: float,
    settings: FailoverSettings,
) -> Observation:
    since = now
    if (
        previous is not None
        and 0 <= now - previous.checked_at <= 2 * settings.poll_interval
        and pointer == replace(previous.pointer, cleanup=pointer.cleanup)
    ):
        since = previous.since

    return Observation(pointer=pointer, since=since, checked_at=now)
