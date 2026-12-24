import asyncio
from typing import TYPE_CHECKING, override

from confluent_kafka import KafkaException, Producer
from faststream.confluent.publisher.producer import AsyncConfluentFastProducerImpl

from src.infra.adapters.message_broker.exception import (
    KafkaMetadataUnavailableException,
    KafkaTopologyMismatchException,
)

if TYPE_CHECKING:
    from fast_depends.library.serializer import SerializerProto
    from faststream._internal.parser import CodecProto
    from faststream.confluent.helpers.client import AsyncConfluentProducer


class GuildKafkaProducer(AsyncConfluentFastProducerImpl):
    def __init__(self, *, cluster_id: str) -> None:
        super().__init__(parser=None, decoder=None)
        self._cluster_id = cluster_id
        self._client: Producer | None = None

    @override
    def connect(
        self,
        producer: AsyncConfluentProducer,
        serializer: SerializerProto | None,
        codec: CodecProto | None = None,
    ) -> None:
        super().connect(producer, serializer, codec)
        self._client = producer.producer

    @override
    async def disconnect(self) -> None:
        self._client = None
        await super().disconnect()

    def check_cluster(self, timeout: float = 0) -> None:
        client = self._client
        if client is None:
            raise KafkaMetadataUnavailableException()

        try:
            actual = client.cluster_id(timeout)
        except KafkaException as error:
            raise KafkaMetadataUnavailableException() from error

        if not actual:
            raise KafkaMetadataUnavailableException()

        if actual != self._cluster_id:
            raise KafkaTopologyMismatchException()

    async def verify_connection(self, timeout_ms: int) -> None:
        await asyncio.to_thread(self.check_cluster, timeout_ms / 1000)
