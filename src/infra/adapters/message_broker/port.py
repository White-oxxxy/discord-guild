from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.infra.adapters.message_broker.message import Message


@dataclass
class MessageBroker(ABC):
    @abstractmethod
    async def publish_message(
        self,
        key: str | None,
        queue_name: str,
        p_message: Message,
    ) -> None: ...
