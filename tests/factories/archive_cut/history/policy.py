from datetime import datetime, timedelta
from uuid import uuid7

from httpx2 import Response

from tests.factories.archive_cut.history.model import HistoryRetention, SnapshotRef
from tests.factories.archive_cut.history.reader import live_pins
from tests.factories.archive_cut.history.versions import reference, retention_floor
from tests.factories.archive_cut.manifest import InvalidArchiveCut, ReadyCut
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.inventory_cleanup import server_time


async def initial_history(
    cuts: ChangefeedCuts,
    ready: ReadyCut,
    response: Response,
    *,
    lifetime: timedelta,
    page_size: int,
) -> HistoryRetention:
    head = reference(ready, response)
    now = server_time(response)
    before = await retention_floor(cuts, head.version_id, now - lifetime, page_size)
    return seal_history(head, now, lifetime=lifetime, before=before, previous=None)


def seal_history(
    head: SnapshotRef,
    now: datetime,
    *,
    lifetime: timedelta,
    before: datetime | None,
    previous: HistoryRetention | None,
) -> HistoryRetention:
    if head.written_at > now:
        raise InvalidArchiveCut("Changefeed version time is in the future")

    if (
        previous
        and previous.before is not None
        and (before is None or before < previous.before)
    ):
        raise InvalidArchiveCut("Changefeed retention boundary regressed")

    pins = live_pins(previous, now) if previous else ()
    protected = dict.fromkeys(pin.target for pin in pins)
    return HistoryRetention(
        revision=uuid7(),
        lifetime=lifetime,
        before=before,
        protected=tuple(protected),
        pins=pins,
    )
