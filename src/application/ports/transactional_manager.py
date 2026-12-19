from abc import ABC, abstractmethod
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass


@dataclass
class TransactionalManager(ABC):
    @abstractmethod
    def transaction(
        self,
        *,
        nested: bool = False,
    ) -> AbstractAsyncContextManager[object]: ...

    @abstractmethod
    async def commit(self) -> None: ...

    @abstractmethod
    async def flush(self) -> None: ...
