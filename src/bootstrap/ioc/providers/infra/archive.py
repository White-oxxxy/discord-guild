from dishka import Provider, Scope, provide

from src.infra.adapters.archive.inventory.blocks import InventoryBlocks
from src.infra.adapters.archive.inventory.builder import InventoryBuilder
from src.infra.adapters.archive.inventory.local.cleanup import InventoryCleanup
from src.infra.adapters.archive.inventory.reader import InventoryReader
from src.infra.adapters.archive.inventory.source import InventorySourceReader
from src.infra.adapters.archive.inventory.validator import InventoryCheckpointValidator
from src.infra.adapters.archive.settings import ArchiveSettings
from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter
from src.infra.adapters.s3.settings import S3Settings


class ArchiveProvider(Provider):
    validator = provide(InventoryCheckpointValidator, scope=Scope.APP)

    @provide(scope=Scope.REQUEST)
    def reader(
        self,
        storage: S3ObjectStorageAdapter,
        s3: S3Settings,
        settings: ArchiveSettings,
        validator: InventoryCheckpointValidator,
    ) -> InventoryReader:
        return InventoryReader(
            _storage=storage,
            _settings=settings,
            _bucket=s3.bucket,
            _validator=validator,
        )


class InventoryProvider(Provider):
    source = provide(InventorySourceReader, scope=Scope.APP)
    blocks = provide(InventoryBlocks, scope=Scope.APP)
    builder = provide(InventoryBuilder, scope=Scope.REQUEST)


class InventoryCleanupProvider(Provider):
    cleanup = provide(InventoryCleanup, scope=Scope.APP)
