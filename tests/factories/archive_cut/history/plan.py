from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from sqlite3 import Connection, IntegrityError, connect
from typing import Self

from tests.factories.archive_cut.history.versions import ROOT, MetadataVersion
from tests.factories.archive_cut.manifest import ArchiveFile, InvalidArchiveCut


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class PageBounds:
    count: int
    first: str
    last: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class VersionPlan:
    db: Connection

    @classmethod
    @contextmanager
    def open(cls) -> Iterator[Self]:
        with closing(connect("")) as db:
            db.execute("PRAGMA cache_size = -1024")
            db.execute("PRAGMA temp_store = FILE")
            db.execute(
                "CREATE TABLE objects (path TEXT, version TEXT, etag TEXT, expire INTEGER, "
                "PRIMARY KEY (path, version))"
            )
            db.execute(
                "CREATE TABLE retained (path TEXT PRIMARY KEY, count INTEGER, "
                "first_key TEXT, last_key TEXT)"
            )
            db.execute(
                "CREATE TABLE files (path TEXT PRIMARY KEY, version TEXT, digest TEXT)"
            )
            yield cls(db=db)

    def stage(self, version: MetadataVersion, *, expire: bool = True) -> None:
        try:
            self.db.execute(
                "INSERT INTO objects VALUES (?, ?, ?, ?)",
                (version.path, version.version_id, version.etag, expire),
            )
        except IntegrityError as error:
            raise InvalidArchiveCut("Duplicate version in cleanup plan") from error

    def roots(self) -> Iterator[MetadataVersion]:
        rows = self.db.execute(
            "SELECT version, etag FROM objects WHERE path = ? ORDER BY rowid", (ROOT,)
        )
        for version, etag in rows:
            yield MetadataVersion(path=ROOT, version_id=version, etag=etag)

    def mark(self, path: str, bounds: PageBounds) -> None:
        self.db.execute(
            "INSERT INTO retained VALUES (?, ?, ?, ?)",
            (path, bounds.count, bounds.first, bounds.last),
        )

    def bounds(self, path: str) -> PageBounds | None:
        row = self.db.execute(
            "SELECT count, first_key, last_key FROM retained WHERE path = ?", (path,)
        ).fetchone()
        if row is None:
            return None

        return PageBounds(count=row[0], first=row[1], last=row[2])

    def record_files(self, entries: tuple[ArchiveFile, ...]) -> None:
        self.db.executemany(
            "INSERT INTO files VALUES (?, ?, ?)",
            ((entry.key, entry.version_id, entry.digest) for entry in entries),
        )

    def verify_files(self, entries: tuple[ArchiveFile, ...]) -> None:
        for entry in entries:
            row = self.db.execute(
                "SELECT version, digest FROM files WHERE path = ?", (entry.key,)
            ).fetchone()
            if row != (entry.version_id, entry.digest):
                raise InvalidArchiveCut(
                    "Historical file differs from current inventory"
                )

    def expired(self) -> Iterator[MetadataVersion]:
        rows = self.db.execute(
            "SELECT path, version, etag FROM objects "
            "WHERE expire AND NOT EXISTS "
            "(SELECT 1 FROM retained WHERE retained.path = objects.path) "
            "ORDER BY (path = ?) DESC, rowid",
            (ROOT,),
        )
        for path, version, etag in rows:
            yield MetadataVersion(path=path, version_id=version, etag=etag)
