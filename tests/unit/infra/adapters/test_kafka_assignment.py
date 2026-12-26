import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from confluent_kafka import Consumer, TopicPartition

from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.exception import (
    KafkaMetadataUnavailableException,
    KafkaTopologyMismatchException,
)
from src.infra.adapters.message_broker.topology import KafkaRoutes


async def test_assignment_checks_working_cluster_and_revocation() -> None:
    routes = Mock(spec=KafkaRoutes, cluster_id="expected")
    assignment = KafkaAssignment(_routes=routes, _metadata=Mock())
    consumer = Mock(spec=Consumer)
    partitions = [TopicPartition("directory", 0)]

    consumer.cluster_id.return_value = "other"
    assignment.assign(consumer, partitions)

    with pytest.raises(KafkaTopologyMismatchException):
        await assignment.admit("directory", 0)

    consumer.cluster_id.return_value = "expected"
    assignment.assign(consumer, partitions)

    with pytest.raises(KafkaTopologyMismatchException):
        await assignment.admit("directory", 1)

    generation = await assignment.admit("directory", 0)
    assert generation == await assignment.admit("directory", 0)
    routes.verify.assert_awaited_once()
    assignment.check(generation)

    assignment.revoke(consumer, partitions)

    with pytest.raises(KafkaTopologyMismatchException):
        assignment.check(generation)

    with pytest.raises(KafkaTopologyMismatchException):
        await assignment.admit("directory", 0)


async def test_late_verification_cannot_authorize_new_assignment() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def verify(metadata: object) -> None:
        started.set()
        await release.wait()

    routes = Mock(spec=KafkaRoutes, cluster_id="expected")
    routes.verify = AsyncMock(side_effect=verify)
    assignment = KafkaAssignment(_routes=routes, _metadata=Mock())
    consumer = Mock(spec=Consumer)
    consumer.cluster_id.return_value = "expected"
    partitions = [TopicPartition("directory", 0)]
    assignment.assign(consumer, partitions)

    pending = asyncio.create_task(assignment.admit("directory", 0))
    await asyncio.wait_for(started.wait(), timeout=1)
    assignment.revoke(consumer, partitions)
    assignment.assign(consumer, partitions)
    release.set()

    with pytest.raises(KafkaTopologyMismatchException):
        await pending

    assignment.check(await assignment.admit("directory", 0))
    assert routes.verify.await_count == 2


@pytest.mark.parametrize(
    "error", [KafkaTopologyMismatchException(), KafkaMetadataUnavailableException()]
)
async def test_failed_revalidation_invalidates_the_cached_assignment(
    error: Exception,
) -> None:
    routes = Mock(spec=KafkaRoutes, cluster_id="expected")
    routes.verify = AsyncMock(side_effect=[None, error, None])
    assignment = KafkaAssignment(_routes=routes, _metadata=Mock())
    consumer = Mock(spec=Consumer)
    consumer.cluster_id.return_value = "expected"
    assignment.assign(consumer, [TopicPartition("directory", 0)])
    generation = await assignment.admit("directory", 0)

    with pytest.raises(type(error)):
        await assignment.revalidate(generation)

    with pytest.raises(KafkaTopologyMismatchException):
        assignment.check(generation)

    assert await assignment.admit("directory", 0) == generation
    assert routes.verify.await_count == 3
    assignment.check(generation)
