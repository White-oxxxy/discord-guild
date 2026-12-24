from unittest.mock import AsyncMock, Mock

import pytest

from src.infra.adapters.message_broker.adapter import FastStreamKafkaAdapter
from src.infra.adapters.message_broker.exception import (
    KafkaMetadataUnavailableException,
    KafkaTopologyMismatchException,
)
from src.infra.adapters.message_broker.message import Message
from src.infra.adapters.message_broker.producer import GuildKafkaProducer


@pytest.mark.parametrize("after_delivery", [False, True])
async def test_cluster_change_blocks_publication_confirmation(
    after_delivery: bool,
) -> None:
    producer = GuildKafkaProducer(cluster_id="guild")
    driver = Mock()
    driver.producer.cluster_id.side_effect = (
        ["guild", "other"] if after_delivery else ["other"]
    )
    producer.connect(driver, None)
    broker = AsyncMock()
    adapter = FastStreamKafkaAdapter(broker, Mock(), producer)

    with pytest.raises(KafkaTopologyMismatchException):
        await adapter.publish_message("key", "topic", Message(body=b"payload"))

    assert broker.publish.await_count == int(after_delivery)


async def test_unavailable_producer_is_not_authorized() -> None:
    producer = GuildKafkaProducer(cluster_id="guild")
    driver = AsyncMock()
    driver.producer = Mock()
    driver.producer.cluster_id.return_value = None
    producer.connect(driver, None)

    with pytest.raises(KafkaMetadataUnavailableException):
        await producer.verify_connection(500)

    driver.producer.cluster_id.assert_called_once_with(0.5)
    await producer.disconnect()

    with pytest.raises(KafkaMetadataUnavailableException):
        producer.check_cluster()
