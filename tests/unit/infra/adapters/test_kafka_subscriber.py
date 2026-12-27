from unittest.mock import Mock

import pytest
from confluent_kafka import (
    OFFSET_INVALID,
    KafkaError,
    KafkaException,
    Message,
    TopicPartition,
)
from faststream.confluent import Topic

from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.subscriber import KafkaConsumer
from src.infra.exception import ConfigError


def test_auto_commit_is_rejected(kafka_assignment: KafkaAssignment) -> None:
    with pytest.raises(ConfigError):
        KafkaConsumer(
            Topic("directory"), assignment=kafka_assignment, enable_auto_commit=True
        )


async def test_offset_errors_cannot_trigger_automatic_reset(
    kafka_subscriber: KafkaConsumer,
) -> None:
    assert kafka_subscriber.config["auto.offset.reset"] == "error"
    assert kafka_subscriber.config["enable.auto.commit"] is False
    assert kafka_subscriber.config["enable.auto.offset.store"] is False


@pytest.mark.parametrize(
    ("code", "offset", "outcome"),
    [
        (KafkaError._AUTO_OFFSET_RESET, OFFSET_INVALID, "missing"),
        (KafkaError._AUTO_OFFSET_RESET, 7, "out_of_range"),
        (KafkaError.OFFSET_OUT_OF_RANGE, 0, "out_of_range"),
        (KafkaError._LOG_TRUNCATION, 3, "truncated"),
        (KafkaError._NO_OFFSET, OFFSET_INVALID, "missing"),
    ],
)
async def test_block_is_limited_to_one_partition_and_assignment(
    kafka_subscriber: KafkaConsumer,
    kafka_driver: Mock,
    kafka_assignment: KafkaAssignment,
    caplog: pytest.LogCaptureFixture,
    code: int,
    offset: int,
    outcome: str,
) -> None:
    generation = await kafka_assignment.admit("directory", 0)
    failed = Message("directory", 0, offset, value=b"private", error=KafkaError(code))
    available = Message("directory", 1, 0)
    recovered = Message("directory", 0, 0)
    kafka_driver.poll.side_effect = [failed, failed, available, recovered]

    assert await kafka_subscriber.getone() is None
    assert await kafka_subscriber.getone() is None
    assert await kafka_subscriber.getone() is available
    kafka_driver.pause.assert_called_once_with([TopicPartition("directory", 0)])
    kafka_driver.commit.assert_not_called()
    kafka_driver.store_offsets.assert_not_called()

    assert len(caplog.records) == 1
    assert vars(caplog.records[0])["outcome"] == outcome
    assert "private" not in repr(vars(caplog.records[0]))
    kafka_assignment.check(generation, partition=("directory", 1))

    with pytest.raises(KafkaTopologyMismatchException):
        await kafka_assignment.admit("directory", 0)

    with pytest.raises(KafkaTopologyMismatchException):
        kafka_assignment.check(generation, partition=("directory", 0))

    owned = [TopicPartition("directory", 0)]
    kafka_assignment.revoke(kafka_driver, owned)
    kafka_assignment.assign(kafka_driver, owned)

    assert await kafka_subscriber.getone() is recovered
    assert await kafka_assignment.admit("directory", 0) != generation


async def test_failed_pause_still_blocks_later_records(
    kafka_subscriber: KafkaConsumer,
    kafka_driver: Mock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    failure = KafkaError(KafkaError._AUTO_OFFSET_RESET)
    kafka_driver.pause.side_effect = KafkaException(KafkaError(KafkaError._STATE))
    kafka_driver.poll.side_effect = [
        Message("directory", 0, 2, error=failure),
        Message("directory", 0, 3),
    ]

    assert await kafka_subscriber.getone() is None
    assert await kafka_subscriber.getone() is None
    assert "pause failed" in caplog.text


async def test_batch_does_not_expose_records_from_blocked_partition(
    kafka_subscriber: KafkaConsumer, kafka_driver: Mock
) -> None:
    healthy = Message("directory", 1, 0)
    kafka_driver.consume.return_value = [
        Message("directory", 0, 0),
        Message("directory", 0, 1, error=KafkaError(KafkaError._AUTO_OFFSET_RESET)),
        healthy,
        Message("directory", 0, 4),
    ]

    assert await kafka_subscriber.getmany(max_records=4) == (healthy,)
    kafka_driver.consume.assert_called_once_with(num_messages=4, timeout=0.1)


async def test_unrelated_errors_and_idle_polls_do_not_pause(
    kafka_subscriber: KafkaConsumer, kafka_driver: Mock
) -> None:
    kafka_driver.poll.side_effect = [
        None,
        Message("directory", 0, error=KafkaError(KafkaError._TRANSPORT)),
    ]

    assert await kafka_subscriber.getone() is None
    assert await kafka_subscriber.getone() is None
    kafka_driver.pause.assert_not_called()
