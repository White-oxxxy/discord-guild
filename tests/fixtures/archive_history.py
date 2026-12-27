from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import pytest
from httpx2 import AsyncClient, Response

from tests.factories.archive_cut.cleanup import ArchiveCollector
from tests.factories.archive_cut.history.pins import SnapshotPins
from tests.factories.archive_cut.history.reader import ArchiveHistory
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.s3_inventory import storage
from tests.fixtures.changefeed import enable_versioning

DAY = timedelta(days=1)
LIFETIME = 7 * DAY
GRACE = timedelta(hours=1)


class ArchiveClock:
    def __init__(self, url: str) -> None:
        self.url = url
        self.now = datetime(2026, 12, 1, tzinfo=UTC)
        self.written: dict[str, datetime] = {}

    def attach(self, client: AsyncClient) -> None:
        client.event_hooks["response"].append(self.adjust)

    async def adjust(self, response: Response) -> None:
        request = response.request
        if str(request.url).partition("?")[0] != self.url:
            return

        response.headers["date"] = format_datetime(self.now, usegmt=True)
        version = response.headers.get("x-amz-version-id")
        if not version or not response.is_success:
            return

        if request.method == "PUT":
            self.written[version] = self.now
        elif request.method == "GET" and version in self.written:
            response.headers["last-modified"] = format_datetime(
                self.written[version], usegmt=True
            )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class HistoryStand:
    cuts: ChangefeedCuts
    history: ArchiveHistory
    collector: ArchiveCollector
    pins: SnapshotPins
    clock: ArchiveClock


async def versioned_history(cuts: ChangefeedCuts) -> HistoryStand:
    async with storage(cuts.checkpoint.rpartition("/")[0]) as client:
        await enable_versioning(client)

    clock = ArchiveClock(cuts.url)
    clock.attach(cuts.archive)
    history = ArchiveHistory(cuts=cuts, page_size=2)
    return HistoryStand(
        cuts=cuts,
        history=history,
        collector=ArchiveCollector(
            cuts=cuts, grace=GRACE, history_lifetime=LIFETIME, page_size=2
        ),
        pins=SnapshotPins(history=history),
        clock=clock,
    )


@pytest.fixture
async def history_stand(versioned_cuts: ChangefeedCuts) -> HistoryStand:
    return await versioned_history(versioned_cuts)
