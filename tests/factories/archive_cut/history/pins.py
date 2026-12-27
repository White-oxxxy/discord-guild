from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from uuid import uuid7

from httpx2 import TransportError

from tests.factories.archive_cut.history.model import (
    MAX_PINS,
    HistoryRetention,
    PinRequest,
    SnapshotPin,
    SnapshotRef,
)
from tests.factories.archive_cut.history.reader import (
    ArchiveHistory,
    live_pins,
    retention_of,
)
from tests.factories.archive_cut.manifest import InvalidArchiveCut, validate_snapshot
from tests.factories.inventory_cleanup import server_time


def check_deadline(until: datetime | None, now: datetime) -> None:
    if until is not None and (until.utcoffset() != timedelta() or until <= now):
        raise InvalidArchiveCut("Invalid changefeed pin expiration")


def needs_creation(
    history: HistoryRetention, request: PinRequest, now: datetime
) -> bool:
    pin = request.pin
    if pin.id.version != 7 or request.revision.version != 7:
        raise InvalidArchiveCut("Invalid changefeed pin request")

    check_deadline(pin.expires_at, now)
    for stored in history.pins:
        if stored.id != pin.id:
            continue

        if stored != pin:
            raise InvalidArchiveCut("Conflicting changefeed pin request")

        return False

    if history.before and pin.target.written_at < history.before:
        raise InvalidArchiveCut("Cannot reopen retired changefeed history")

    if history.revision != request.revision:
        raise InvalidArchiveCut("Stale changefeed pin request")

    if len(live_pins(history, now)) >= MAX_PINS:
        raise InvalidArchiveCut("Changefeed pin limit reached")

    return True


def change_pins(
    history: HistoryRetention,
    now: datetime,
    original: PinRequest | SnapshotPin,
    renewal: SnapshotPin | None = None,
) -> HistoryRetention | None:
    pins = {pin.id: pin for pin in live_pins(history, now)}

    if isinstance(original, PinRequest):
        if not needs_creation(history, original, now):
            return None

        pins[original.pin.id] = original.pin
    else:
        stored = pins.get(original.id)
        if stored == renewal:
            return None

        if stored != original:
            raise InvalidArchiveCut("Stale changefeed pin")

        if renewal is None:
            del pins[original.id]
        else:
            check_deadline(renewal.expires_at, now)
            pins[original.id] = renewal

    removed = any(pin.id not in pins for pin in history.pins)
    return replace(
        history,
        revision=uuid7() if removed else history.revision,
        pins=tuple(pins.values()),
    )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SnapshotPins:
    history: ArchiveHistory

    async def prepare(
        self, target: SnapshotRef, *, until: datetime | None
    ) -> PinRequest:
        ready, response = await self.history.current()
        validate_snapshot(target, ready.cut)
        check_deadline(until, server_time(response))

        return PinRequest(
            revision=retention_of(ready).revision,
            pin=SnapshotPin(id=uuid7(), target=target, expires_at=until),
        )

    async def pin(self, request: PinRequest) -> SnapshotPin:
        ready, response = await self.history.current()
        validate_snapshot(request.pin.target, ready.cut)
        if not needs_creation(retention_of(ready), request, server_time(response)):
            return request.pin

        await self.history.check_versions(request.pin.target)
        await self._change(request)
        return request.pin

    async def renew(self, pin: SnapshotPin, *, until: datetime | None) -> SnapshotPin:
        if pin.expires_at is None or (
            until is not None
            and (until.utcoffset() != timedelta() or until <= pin.expires_at)
        ):
            raise InvalidArchiveCut("Pin renewal must extend its lifetime")

        renewed = replace(pin, expires_at=until)
        await self._change(pin, renewed)
        return renewed

    async def release(self, pin: SnapshotPin) -> None:
        await self._change(pin)

    async def _change(
        self,
        original: PinRequest | SnapshotPin,
        renewal: SnapshotPin | None = None,
    ) -> None:
        attempts = 4
        for attempt in range(attempts + 1):
            ready, response = await self.history.current()
            window = ready.cleanup
            if window is None:
                raise InvalidArchiveCut("Missing changefeed cleanup window")

            changed = change_pins(
                retention_of(ready), server_time(response), original, renewal
            )
            if changed is None:
                return

            if attempt == attempts:
                break

            proposed = replace(ready, cleanup=replace(window, history=changed))
            try:
                if await self.history.cuts.publish_manifest(proposed, response):
                    return
            except TransportError:
                continue

        raise InvalidArchiveCut("Unconfirmed changefeed pin")
