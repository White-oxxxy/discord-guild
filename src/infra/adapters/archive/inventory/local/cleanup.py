import fcntl
import os
from collections.abc import Generator
from contextlib import ExitStack
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from time import time_ns
from typing import Literal

from src.infra.adapters.archive.inventory.exception import InventoryCleanupException
from src.infra.adapters.archive.inventory.local.inspection import (
    InventoryCandidate,
    inspect_staging,
)
from src.infra.adapters.archive.inventory.local.staging import (
    MARKER,
    PENDING,
    STAGING_PREFIX,
    open_directory,
)
from src.infra.adapters.archive.settings import InventorySettings

type CleanupStatus = Literal[
    "active", "recent", "skipped", "eligible", "removed", "failed"
]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryCleanupEntry:
    status: CleanupStatus
    directory: str | None = None
    cut: Decimal | None = None


def _matches(parent: int, name: str, descriptor: int) -> bool:
    return os.path.samestat(os.lstat(name, dir_fd=parent), os.fstat(descriptor))


def _unchanged(parent: int, name: str, expected: os.stat_result) -> bool:
    current = os.lstat(name, dir_fd=parent)
    return (
        os.path.samestat(current, expected)
        and current.st_ctime_ns == expected.st_ctime_ns
        and current.st_mtime_ns == expected.st_mtime_ns
        and current.st_nlink == 1
        and current.st_size == expected.st_size
    )


def _remove(parent: int, root: int, candidate: InventoryCandidate) -> bool:
    name = candidate.attempt.directory
    if not _matches(parent, name, root):
        return False

    if not _unchanged(root, MARKER, candidate.marker):
        return False

    pending = candidate.pending

    if pending is not None:
        if not _matches(root, PENDING, pending):
            return False

        for part, info in candidate.files.items():
            if not _unchanged(pending, part, info):
                return False

        for part in candidate.files:
            os.unlink(part, dir_fd=pending)

        if not _matches(root, PENDING, pending):
            return False

        os.rmdir(PENDING, dir_fd=root)

    if not _matches(parent, name, root):
        return False

    os.unlink(MARKER, dir_fd=root)
    os.rmdir(name, dir_fd=parent)
    return True


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryCleanup:
    _settings: InventorySettings

    def scan(
        self,
        directory: Path,
        *,
        apply: bool = False,
    ) -> Generator[InventoryCleanupEntry]:
        cutoff = time_ns() - self._settings.staging_retention_seconds * 1_000_000_000

        try:
            with ExitStack() as stack:
                parent = open_directory(directory, stack)

                with os.scandir(parent) as entries:
                    for entry in entries:
                        if not entry.name.startswith(STAGING_PREFIX):
                            continue

                        if not entry.is_dir(follow_symlinks=False):
                            yield InventoryCleanupEntry(status="skipped")
                            continue

                        try:
                            result = self._inspect(parent, entry.name, cutoff, apply)
                        except FileNotFoundError:
                            result = InventoryCleanupEntry(status="skipped")
                        except OSError:
                            result = InventoryCleanupEntry(status="failed")

                        yield result

        except OSError as error:
            raise InventoryCleanupException() from error

    @staticmethod
    def _inspect(
        parent: int,
        name: str,
        cutoff: int,
        apply: bool,
    ) -> InventoryCleanupEntry:
        with ExitStack() as stack:
            root = open_directory(name, stack, parent=parent)
            if os.fstat(root).st_dev != os.fstat(parent).st_dev:
                return InventoryCleanupEntry(status="skipped")

            os.lstat(MARKER, dir_fd=root)

            try:
                fcntl.flock(root, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return InventoryCleanupEntry(status="active")

            candidate = inspect_staging(root, name, stack)
            if candidate is None or not _matches(parent, name, root):
                return InventoryCleanupEntry(status="skipped")

            status: CleanupStatus
            if candidate.modified_ns > cutoff:
                status = "recent"
            elif not apply:
                status = "eligible"
            elif _remove(parent, root, candidate):
                status = "removed"
            else:
                status = "skipped"

            return InventoryCleanupEntry(
                status=status,
                directory=name,
                cut=candidate.attempt.cut,
            )
