import fcntl
import os
from contextlib import ExitStack
from dataclasses import dataclass
from decimal import Decimal
from errno import EEXIST, ENOTEMPTY
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal, Self

from msgspec import json

from src.infra.adapters.archive.inventory.exception import (
    InventoryDestinationExistsException,
    InventoryFileException,
    InventoryPublicationUnconfirmedException,
)

STAGING_PREFIX = ".guild-inventory-"
MARKER = "attempt.json"
PENDING = "pending"
RECEIPT = "receipt.json"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryAttempt:
    format: Literal["guild-inventory-v1"]
    directory: str
    inode: int
    pending_inode: int
    cut: Decimal


def open_directory(
    path: Path | str,
    stack: ExitStack,
    *,
    parent: int | None = None,
) -> int:
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    descriptor = os.open(path, flags, dir_fd=parent)
    stack.callback(os.close, descriptor)

    return descriptor


def _write_file(path: Path, content: bytes) -> None:
    with path.open("xb", buffering=0) as file:
        if file.write(content) != len(content):
            raise InventoryFileException()

        os.fsync(file.fileno())


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryStaging:
    pending: Path
    _root: int
    _parent: int

    @classmethod
    def open(cls, parent: Path, stack: ExitStack) -> Self:
        descriptors = stack.enter_context(ExitStack())
        parent_fd = open_directory(parent, descriptors)
        temp = stack.enter_context(
            TemporaryDirectory(dir=parent, prefix=STAGING_PREFIX)
        )

        root = open_directory(temp, descriptors)
        fcntl.flock(root, fcntl.LOCK_EX | fcntl.LOCK_NB)

        pending = Path(temp) / PENDING
        pending.mkdir(mode=0o700)

        return cls(pending=pending, _root=root, _parent=parent_fd)

    def prepare(self, cut: Decimal) -> None:
        root = self.pending.parent
        attempt = InventoryAttempt(
            format="guild-inventory-v1",
            directory=root.name,
            inode=os.fstat(self._root).st_ino,
            pending_inode=self.pending.stat().st_ino,
            cut=cut,
        )

        _write_file(root / MARKER, json.encode(attempt))
        os.fsync(self._root)
        os.fsync(self._parent)

    def seal(self, receipt: bytes) -> None:
        _write_file(self.pending / RECEIPT, receipt)

        with ExitStack() as stack:
            os.fsync(open_directory(self.pending, stack))

    def publish(self, destination: Path) -> None:
        if destination.exists(follow_symlinks=False):
            raise InventoryDestinationExistsException()

        try:
            self.pending.rename(destination)
        except OSError as error:
            if error.errno in (EEXIST, ENOTEMPTY):
                raise InventoryDestinationExistsException() from error
            raise

        try:
            os.fsync(self._parent)
            os.fsync(self._root)
        except OSError as error:
            raise InventoryPublicationUnconfirmedException() from error
