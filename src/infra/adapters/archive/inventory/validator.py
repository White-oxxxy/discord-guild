import re
from decimal import Decimal
from uuid import UUID

from src.infra.adapters.archive.exception import (
    InvalidInventoryCheckpointException,
    InventoryReferenceMismatchException,
    InventoryReferenceUnavailableException,
)
from src.infra.adapters.archive.inventory.checkpoint import (
    CHECKPOINT_VERSION,
    InventoryCheckpoint,
    InventoryReference,
)
from src.infra.adapters.archive.inventory.exception import (
    InvalidInventoryCutException,
    InvalidInventoryReceiptException,
    InventoryComparisonException,
    InventoryOriginMismatchException,
)
from src.infra.adapters.archive.inventory.origin import (
    InventoryOrigin,
    InventorySnapshot,
)
from src.infra.adapters.archive.inventory.receipt import (
    RECEIPT_VERSION,
    InventoryReceipt,
    InventoryVersion,
    layout_revision,
)
from src.infra.adapters.archive.settings import INITIAL_BLOCK_SIZE


def valid_cut(cut: Decimal) -> bool:
    if not isinstance(cut, Decimal) or not cut.is_finite() or not 1 <= cut < 2**63:
        return False

    exponent = cut.as_tuple().exponent

    return isinstance(exponent, int) and exponent >= -10


def valid_digest(digest: str) -> bool:
    return re.fullmatch(r"[0-9a-f]{64}", digest) is not None


def valid_origin(origin: InventoryOrigin) -> bool:
    return (
        isinstance(origin.cluster_id, UUID)
        and origin.cluster_id.int != 0
        and type(origin.database_id) is int
        and 0 < origin.database_id < 2**32
    )


class InventoryReceiptValidator:
    @classmethod
    def validate(cls, receipt: InventoryReceipt) -> None:
        cls._validate_version(receipt)

        if receipt.heads_bytes < 0 or receipt.blocks_bytes < 0:
            raise InvalidInventoryReceiptException()

        previous = receipt.compared_to
        if previous is None:
            return

        cls._validate_version(previous)

        if (
            receipt.cut < previous.cut
            or (previous.origin is not None and receipt.origin != previous.origin)
            or receipt.layout_revision != layout_revision(receipt.size, previous)
            or (previous.stream_origins is not None and receipt.stream_origins is None)
            or (
                receipt.cut == previous.cut
                and not cls._same_snapshot(receipt, previous)
            )
        ):
            raise InvalidInventoryReceiptException()

    @staticmethod
    def _validate_version(version: InventoryVersion) -> None:
        if version.format_version == 1:
            if version.origin is not None:
                raise InvalidInventoryReceiptException()

        elif (
            version.format_version != RECEIPT_VERSION
            or version.origin is None
            or not valid_origin(version.origin)
            or version.stream_origins is None
        ):
            raise InvalidInventoryReceiptException()

        if (
            not valid_cut(version.cut)
            or version.size <= 0
            or version.layout_revision < 0
            or (version.layout_revision == 0 and version.size != INITIAL_BLOCK_SIZE)
            or not valid_digest(version.heads)
            or not valid_digest(version.blocks)
            or (
                version.stream_origins is not None
                and not valid_digest(version.stream_origins)
            )
        ):
            raise InvalidInventoryReceiptException()

    @staticmethod
    def validate_baseline(
        previous: InventoryReceipt,
        snapshot: InventorySnapshot,
        size: int,
    ) -> None:
        if previous.origin is not None and previous.origin != snapshot.origin:
            raise InventoryOriginMismatchException()

        if snapshot.cut < previous.cut or (
            snapshot.cut == previous.cut and size != previous.size
        ):
            raise InvalidInventoryCutException()

    @classmethod
    def validate_result(cls, receipt: InventoryReceipt) -> None:
        previous = receipt.compared_to

        if (
            previous is not None
            and receipt.cut == previous.cut
            and not cls._same_snapshot(receipt, previous)
        ):
            raise InventoryComparisonException(part="same cut")

    @staticmethod
    def _same_snapshot(receipt: InventoryReceipt, previous: InventoryVersion) -> bool:
        return (
            receipt.size == previous.size
            and receipt.layout_revision == previous.layout_revision
            and receipt.heads == previous.heads
            and receipt.blocks == previous.blocks
            and (
                previous.stream_origins is None
                or receipt.stream_origins == previous.stream_origins
            )
        )


class InventoryCheckpointValidator:
    @classmethod
    def validate(cls, checkpoint: InventoryCheckpoint, scope: str) -> None:
        if checkpoint.format_version not in (1, 2, 3, 4, CHECKPOINT_VERSION):
            raise InvalidInventoryCheckpointException()

        if not checkpoint.generation.int or checkpoint.scope not in (None, scope):
            raise InvalidInventoryCheckpointException()

        if checkpoint.scope is None and checkpoint.format_version != 1:
            raise InvalidInventoryCheckpointException()

        cls._validate_layout(checkpoint)
        cls._validate_origin(checkpoint)
        cls._validate_writer(checkpoint)
        cls._validate_cleanup(checkpoint)

        if not valid_cut(checkpoint.cut):
            raise InvalidInventoryCheckpointException()

        full = checkpoint.last_full_cut
        if full is not None and (
            checkpoint.scope is None or not valid_cut(full) or full > checkpoint.cut
        ):
            raise InvalidInventoryCheckpointException()

        for digest in (checkpoint.heads, checkpoint.blocks):
            if not valid_digest(digest):
                raise InvalidInventoryCheckpointException()

    @staticmethod
    def _validate_origin(checkpoint: InventoryCheckpoint) -> None:
        if checkpoint.format_version < CHECKPOINT_VERSION:
            if checkpoint.origin is not None or checkpoint.stream_origins is not None:
                raise InvalidInventoryCheckpointException()

            return

        if (
            checkpoint.origin is None
            or not valid_origin(checkpoint.origin)
            or checkpoint.stream_origins is None
            or not valid_digest(checkpoint.stream_origins)
        ):
            raise InvalidInventoryCheckpointException()

    @staticmethod
    def validate_reference(
        reference: InventoryReference,
        previous: InventoryVersion,
    ) -> None:
        checkpoint = reference.checkpoint

        if (
            checkpoint.format_version != CHECKPOINT_VERSION
            or reference.etag is None
            or not re.fullmatch(r'"[!#-~]+"', reference.etag)
        ):
            raise InventoryReferenceUnavailableException()

        if (
            previous.format_version != RECEIPT_VERSION
            or previous.origin != checkpoint.origin
            or previous.cut != checkpoint.cut
            or previous.size != checkpoint.size
            or previous.layout_revision != checkpoint.layout_revision
            or previous.heads != checkpoint.heads
            or previous.blocks != checkpoint.blocks
            or previous.stream_origins != checkpoint.stream_origins
        ):
            raise InventoryReferenceMismatchException()

    @staticmethod
    def _validate_layout(checkpoint: InventoryCheckpoint) -> None:
        if checkpoint.size <= 0 or checkpoint.layout_revision < 0:
            raise InvalidInventoryCheckpointException()

        if checkpoint.layout_revision == 0 and (
            checkpoint.size != INITIAL_BLOCK_SIZE or checkpoint.format_version == 2
        ):
            raise InvalidInventoryCheckpointException()

        if checkpoint.layout_revision > 0 and checkpoint.format_version == 1:
            raise InvalidInventoryCheckpointException()

    @staticmethod
    def _validate_writer(checkpoint: InventoryCheckpoint) -> None:
        writer = checkpoint.writer_id
        heartbeat = checkpoint.heartbeat_id

        if checkpoint.format_version < 3 and writer is not None:
            raise InvalidInventoryCheckpointException()

        if checkpoint.format_version >= 3 and (writer is None or not writer.int):
            raise InvalidInventoryCheckpointException()

        if checkpoint.format_version < 4 and heartbeat is not None:
            raise InvalidInventoryCheckpointException()

        if checkpoint.format_version >= 4 and (
            heartbeat is None or not heartbeat.int or heartbeat == writer
        ):
            raise InvalidInventoryCheckpointException()

    @staticmethod
    def _validate_cleanup(checkpoint: InventoryCheckpoint) -> None:
        window = checkpoint.cleanup

        if window is None:
            if checkpoint.upload_epoch != 0:
                raise InvalidInventoryCheckpointException()

            return

        if checkpoint.scope is None or not 1 <= window.open_epoch < 10**20:
            raise InvalidInventoryCheckpointException()

        if not 0 <= checkpoint.upload_epoch <= window.open_epoch:
            raise InvalidInventoryCheckpointException()

        if (
            checkpoint.upload_epoch < window.open_epoch
            and checkpoint.generation != window.protected
        ):
            raise InvalidInventoryCheckpointException()

        if window.delete_after is not None and window.delete_after.tzinfo is None:
            raise InvalidInventoryCheckpointException()
