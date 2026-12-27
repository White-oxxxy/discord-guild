import os
import stat
from contextlib import ExitStack
from dataclasses import dataclass
from decimal import InvalidOperation

from msgspec import DecodeError, json

from src.infra.adapters.archive.inventory.local.staging import (
    MARKER,
    PENDING,
    RECEIPT,
    InventoryAttempt,
    open_directory,
)
from src.infra.adapters.archive.inventory.validator import valid_cut

_MARKER_LIMIT = 1024
_FILES = frozenset({"heads", "blocks", RECEIPT})


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryCandidate:
    attempt: InventoryAttempt
    modified_ns: int
    marker: os.stat_result
    pending: int | None
    files: dict[str, os.stat_result]


def _private_directory(info: os.stat_result) -> bool:
    return (
        stat.S_ISDIR(info.st_mode)
        and info.st_uid == os.geteuid()
        and not info.st_mode & 0o077
    )


def _regular_file(info: os.stat_result) -> bool:
    return (
        stat.S_ISREG(info.st_mode)
        and info.st_uid == os.geteuid()
        and info.st_nlink == 1
    )


def _read_marker(root: int, marker: os.stat_result) -> InventoryAttempt | None:
    if not _regular_file(marker) or marker.st_size > _MARKER_LIMIT:
        return None

    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    descriptor = os.open(MARKER, flags, dir_fd=root)

    try:
        if not os.path.samestat(os.fstat(descriptor), marker):
            return None

        data = os.read(descriptor, _MARKER_LIMIT + 1)
    finally:
        os.close(descriptor)

    if len(data) != marker.st_size:
        return None

    try:
        attempt = json.decode(data, type=InventoryAttempt)
    except (DecodeError, InvalidOperation, ValueError):
        return None

    if not valid_cut(attempt.cut) or json.encode(attempt) != data:
        return None

    return attempt


def inspect_staging(
    root: int,
    name: str,
    stack: ExitStack,
) -> InventoryCandidate | None:
    directory = os.fstat(root)
    if not _private_directory(directory):
        return None

    with os.scandir(root) as entries:
        if any(entry.name not in (MARKER, PENDING) for entry in entries):
            return None

    marker = os.lstat(MARKER, dir_fd=root)
    if marker.st_dev != directory.st_dev:
        return None

    attempt = _read_marker(root, marker)

    if (
        attempt is None
        or attempt.directory != name
        or attempt.inode != directory.st_ino
    ):
        return None

    modified = max(directory.st_mtime_ns, marker.st_mtime_ns)
    files: dict[str, os.stat_result] = {}
    pending = None

    try:
        info = os.lstat(PENDING, dir_fd=root)
    except FileNotFoundError:
        info = None

    if info is not None:
        if (
            not _private_directory(info)
            or info.st_dev != directory.st_dev
            or info.st_ino != attempt.pending_inode
        ):
            return None

        pending = open_directory(PENDING, stack, parent=root)
        if not os.path.samestat(info, os.fstat(pending)):
            return None

        modified = max(modified, info.st_mtime_ns)

        with os.scandir(pending) as entries:
            for entry in entries:
                if entry.name not in _FILES:
                    return None

                file = entry.stat(follow_symlinks=False)
                if not _regular_file(file) or file.st_dev != directory.st_dev:
                    return None

                files[entry.name] = file
                modified = max(modified, file.st_mtime_ns)

    return InventoryCandidate(
        attempt=attempt,
        modified_ns=modified,
        marker=marker,
        pending=pending,
        files=files,
    )
