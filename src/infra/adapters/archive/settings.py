from dataclasses import dataclass

INITIAL_BLOCK_SIZE = 32
DEFAULT_FILE_LIMIT = 1_073_741_824


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ArchiveSettings:
    checkpoint_bucket: str
    checkpoint_key: str
    max_checkpoint_bytes: int = 65_536
    max_file_bytes: int = DEFAULT_FILE_LIMIT
    chunk_size: int = 65_536
    timeout_seconds: int = 120


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventorySettings:
    page_size: int = 64
    page_growth_factor: int = 8
    staging_retention_seconds: int = 86_400
    block_size: int = INITIAL_BLOCK_SIZE
    max_page_bytes: int = 8_388_608
    max_receipt_bytes: int = 65_536
    buffer_bytes: int = 65_536
    max_file_bytes: int = DEFAULT_FILE_LIMIT
    timeout_seconds: int = 300
