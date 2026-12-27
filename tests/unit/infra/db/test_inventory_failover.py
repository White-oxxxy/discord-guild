from dataclasses import replace
from decimal import Decimal
from uuid import UUID

import pytest
from msgspec import json

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    CleanupWindow,
    InvalidCheckpoint,
    encode_checkpoint,
    validate_checkpoint,
)
from tests.factories.inventory_failover.timing import (
    FailoverSettings,
    observe,
    validate_settings,
)

SETTINGS = FailoverSettings()
POINTER = Checkpoint(
    generation=UUID(int=1),
    cut=Decimal(2),
    size=32,
    heads="a" * 64,
    blocks="b" * 64,
    scope="scope",
    format_version=4,
    writer_id=UUID(int=2),
    heartbeat_id=UUID(int=3),
)


def test_coordinated_format_keeps_older_receipts_readable() -> None:
    validate_checkpoint(POINTER, "scope")
    assert json.decode(encode_checkpoint(POINTER), type=Checkpoint) == POINTER

    manual = replace(POINTER, format_version=3, heartbeat_id=None)
    validate_checkpoint(manual, "scope")
    assert b"heartbeat_id" not in encode_checkpoint(manual)


@pytest.mark.parametrize(
    "pointer",
    [
        replace(POINTER, format_version=3),
        replace(POINTER, writer_id=None),
        replace(POINTER, heartbeat_id=None),
        replace(POINTER, heartbeat_id=UUID(int=0)),
        replace(POINTER, heartbeat_id=POINTER.writer_id),
    ],
)
def test_incomplete_ownership_is_rejected(pointer: Checkpoint) -> None:
    with pytest.raises(InvalidCheckpoint):
        validate_checkpoint(pointer, "scope")


@pytest.mark.parametrize(
    "settings",
    [
        replace(SETTINGS, renew_interval=0),
        replace(SETTINGS, renew_interval=float("inf")),
        replace(SETTINGS, poll_interval=-1),
        replace(SETTINGS, silence_timeout=float("nan")),
        replace(SETTINGS, silence_timeout=20),
        replace(SETTINGS, jitter=-1),
        replace(SETTINGS, jitter=10),
    ],
)
def test_unsafe_intervals_are_rejected(settings: FailoverSettings) -> None:
    with pytest.raises(InvalidCheckpoint):
        validate_settings(settings)


@pytest.mark.parametrize(
    ("pointer", "now"),
    [
        (replace(POINTER, heartbeat_id=UUID(int=4)), 30),
        (replace(POINTER, writer_id=UUID(int=5)), 30),
        (replace(POINTER, cut=Decimal(3)), 30),
        (replace(POINTER, generation=UUID(int=6)), 30),
        (POINTER, 41),
        (POINTER, 19),
    ],
)
def test_progress_or_a_missed_window_restarts_observation(
    pointer: Checkpoint, now: float
) -> None:
    first = observe(None, POINTER, 0, SETTINGS)
    previous = observe(first, POINTER, 20, SETTINGS)
    assert previous.since == 0
    assert observe(previous, pointer, now, SETTINGS).since == now


def test_cleanup_does_not_confirm_writer_activity() -> None:
    first = observe(None, POINTER, 0, SETTINGS)
    window = CleanupWindow(open_epoch=1, protected=POINTER.generation)
    updated = replace(POINTER, cleanup=window)
    previous = observe(first, updated, 15, SETTINGS)
    current = observe(previous, updated, 30, SETTINGS)

    assert current.since == 0
    assert current.checked_at - current.since == SETTINGS.silence_timeout
