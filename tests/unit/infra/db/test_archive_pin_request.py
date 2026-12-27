from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4, uuid7

import pytest
from msgspec import json

from tests.factories.archive_cut.history.model import (
    MAX_PINS,
    HistoryRetention,
    PinRequest,
    SnapshotPin,
    SnapshotRef,
)
from tests.factories.archive_cut.history.pins import change_pins
from tests.factories.archive_cut.manifest import InvalidArchiveCut

NOW = datetime(2026, 12, 27, tzinfo=UTC)
DAY = timedelta(days=1)
HISTORY = HistoryRetention(revision=uuid7(), lifetime=7 * DAY, before=None)
POINT = SnapshotRef(
    version_id="first",
    digest="a" * 64,
    cut=Decimal("101.0000000001"),
    written_at=NOW - DAY,
)
PIN = SnapshotPin(id=uuid7(), target=POINT, expires_at=None)
REQUEST = PinRequest(revision=HISTORY.revision, pin=PIN)


def test_persisted_request_replays_only_while_the_pin_exists() -> None:
    saved = json.encode(REQUEST)
    restored = json.decode(saved, type=PinRequest)
    assert restored == REQUEST

    pinned = change_pins(HISTORY, NOW, restored)
    assert pinned and pinned.pins == (PIN,)
    assert change_pins(pinned, NOW, restored) is None

    released = change_pins(pinned, NOW, PIN)
    assert released and not released.pins
    assert released.revision != HISTORY.revision
    assert change_pins(released, NOW, PIN) is None

    with pytest.raises(InvalidArchiveCut, match="Stale"):
        change_pins(released, NOW, restored)


@pytest.mark.parametrize(
    "pin",
    [
        replace(PIN, target=replace(POINT, cut=Decimal(10))),
        replace(PIN, target=replace(POINT, version_id="another")),
        replace(PIN, target=replace(POINT, digest="b" * 64)),
        replace(PIN, target=replace(POINT, written_at=NOW)),
        replace(PIN, expires_at=NOW + DAY),
    ],
)
def test_one_key_cannot_represent_different_operations(pin: SnapshotPin) -> None:
    history = replace(HISTORY, pins=(PIN,))
    with pytest.raises(InvalidArchiveCut, match="Conflicting"):
        change_pins(history, NOW, replace(REQUEST, pin=pin))


@pytest.mark.parametrize(
    "intent",
    [
        replace(REQUEST, revision=uuid4()),
        replace(REQUEST, pin=replace(PIN, id=uuid4())),
        replace(REQUEST, pin=replace(PIN, expires_at=NOW)),
        replace(REQUEST, pin=replace(PIN, expires_at=NOW.replace(tzinfo=None))),
    ],
)
def test_invalid_or_expired_key_cannot_create_a_pin(intent: PinRequest) -> None:
    with pytest.raises(InvalidArchiveCut):
        change_pins(HISTORY, NOW, intent)


def test_independent_readers_can_start_from_the_same_revision() -> None:
    other = replace(REQUEST, pin=replace(PIN, id=uuid7()))
    waiting = replace(REQUEST, pin=replace(PIN, id=uuid7()))
    first = change_pins(HISTORY, NOW, REQUEST)
    assert first

    both = change_pins(first, NOW, other)
    assert both and both.pins == (PIN, other.pin)
    remaining = change_pins(both, NOW, PIN)
    assert remaining and remaining.pins == (other.pin,)
    assert remaining.revision != other.revision

    assert change_pins(remaining, NOW, other) is None
    with pytest.raises(InvalidArchiveCut, match="Stale"):
        change_pins(remaining, NOW, REQUEST)
    with pytest.raises(InvalidArchiveCut, match="Stale"):
        change_pins(remaining, NOW, waiting)

    fresh = PinRequest(revision=remaining.revision, pin=replace(PIN, id=uuid7()))
    admitted = change_pins(remaining, NOW, fresh)
    assert admitted and admitted.pins == (other.pin, fresh.pin)


def test_replay_does_not_restore_the_deadline_before_a_renewal() -> None:
    temporary = replace(PIN, expires_at=NOW + DAY)
    previous = replace(HISTORY, pins=(temporary,))
    renewed = change_pins(previous, NOW, temporary, PIN)
    assert renewed and renewed.pins == (PIN,)
    assert change_pins(renewed, NOW, temporary, PIN) is None

    with pytest.raises(InvalidArchiveCut, match="Conflicting"):
        change_pins(renewed, NOW, replace(REQUEST, pin=temporary))
    with pytest.raises(InvalidArchiveCut, match="Stale"):
        change_pins(renewed, NOW, temporary)


def test_expiration_prevents_reuse_before_and_after_pruning() -> None:
    expired = replace(PIN, expires_at=NOW)
    history = replace(HISTORY, pins=(expired,))
    with pytest.raises(InvalidArchiveCut, match="expiration"):
        change_pins(history, NOW, replace(REQUEST, pin=expired))
    with pytest.raises(InvalidArchiveCut, match="Conflicting"):
        change_pins(history, NOW, REQUEST)

    another = replace(REQUEST, pin=replace(PIN, id=uuid7()))
    pruned = change_pins(history, NOW, another)
    assert pruned and pruned.pins == (another.pin,)
    assert pruned.revision != REQUEST.revision
    assert change_pins(pruned, NOW, another) is None
    with pytest.raises(InvalidArchiveCut, match="Stale"):
        change_pins(pruned, NOW, REQUEST)


def test_existing_request_survives_a_full_quota_and_a_sealed_window() -> None:
    others = tuple(replace(PIN, id=uuid7()) for _ in range(MAX_PINS - 1))
    full = replace(
        HISTORY, revision=uuid7(), before=NOW, protected=(POINT,), pins=(*others, PIN)
    )
    assert change_pins(full, NOW, REQUEST) is None

    fresh = PinRequest(revision=full.revision, pin=replace(PIN, id=uuid7()))
    with pytest.raises(InvalidArchiveCut, match="retired"):
        change_pins(full, NOW, fresh)
    with pytest.raises(InvalidArchiveCut, match="limit"):
        change_pins(replace(full, before=None), NOW, fresh)
