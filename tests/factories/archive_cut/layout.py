from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO
from tempfile import SpooledTemporaryFile

from tests.factories.archive_cut.manifest import (
    PAGE_SIZE,
    InvalidArchiveCut,
    PageIndex,
)

DIGEST_SIZE = sha256().digest_size
EPOCH_SIZE = 8
type Buffer = BytesIO | SpooledTemporaryFile[bytes]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class PageReference:
    epoch: int
    digest: str


def index_path(index: PageIndex) -> str:
    if index.epoch == 0:
        return f"index/{index.digest}"

    return f"epoch/{index.epoch:020d}/index/{index.digest}"


def page_path(ref: PageReference, position: int) -> str:
    if ref.epoch == 0:
        return f"page/{ref.digest}"

    return f"epoch/{ref.epoch:020d}/page/{position:020d}-{ref.digest}"


def page_count(index: PageIndex) -> int:
    return (index.file_count + PAGE_SIZE - 1) // PAGE_SIZE


def reference_size(epoch: int) -> int:
    return DIGEST_SIZE + (EPOCH_SIZE if epoch else 0)


def encode_reference(ref: PageReference) -> bytes:
    digest = bytes.fromhex(ref.digest)
    if ref.epoch == 0:
        return digest

    return ref.epoch.to_bytes(EPOCH_SIZE, "big") + digest


def page_reference(source: Buffer, index: PageIndex, position: int) -> PageReference:
    if not 0 <= position < page_count(index):
        raise InvalidArchiveCut("Invalid changefeed page position")

    size = reference_size(index.epoch)
    source.seek(position * size)
    data = source.read(size)
    if len(data) != size:
        raise InvalidArchiveCut("Incomplete changefeed index")

    epoch = int.from_bytes(data[:-DIGEST_SIZE], "big")
    if index.epoch and not 1 <= epoch <= index.epoch:
        raise InvalidArchiveCut("Invalid changefeed page epoch")

    return PageReference(epoch=epoch, digest=data[-DIGEST_SIZE:].hex())
