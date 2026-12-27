from time import monotonic
from uuid import uuid4

import pytest
from confluent_kafka import (
    OFFSET_INVALID,
    Consumer,
    KafkaError,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic
from faststream.confluent.helpers.client import check_msg_error

from tests.factories.kafka import advance_start


def _create_topic(kafka: str) -> str:
    topic = f"offsets-{uuid4()}"
    admin = AdminClient({"bootstrap.servers": kafka})
    admin.create_topics([NewTopic(topic, 2, 1)])[topic].result(timeout=10)

    producer = Producer({"bootstrap.servers": kafka})
    for value in (b"accepted", b"unread", b"retained"):
        producer.produce(topic, value, partition=0)

    producer.produce(topic, b"available", partition=1)
    assert producer.flush(10) == 0

    return topic


def _consumer(kafka: str, group: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": kafka,
            "group.id": group,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "error",
            "partition.assignment.strategy": "roundrobin",
        }
    )


def test_missing_position_at_zero_cannot_prove_first_start(kafka: str) -> None:
    topic = _create_topic(kafka)
    group = str(uuid4())
    partition = TopicPartition(topic, 0)
    client = _consumer(kafka, group)

    try:
        assert client.get_watermark_offsets(partition, timeout=5) == (0, 3)
        assert client.committed([partition], timeout=5)[0].offset == OFFSET_INVALID

        client.commit(offsets=[TopicPartition(topic, 0, 1)], asynchronous=False)
        assert client.committed([partition], timeout=5)[0].offset == 1

    finally:
        client.close()

    admin = AdminClient({"bootstrap.servers": kafka})
    admin.delete_consumer_groups([group])[group].result(timeout=10)

    restarted = _consumer(kafka, group)
    try:
        assert restarted.get_watermark_offsets(partition, timeout=5) == (0, 3)
        assert restarted.committed([partition], timeout=5)[0].offset == OFFSET_INVALID

    finally:
        restarted.close()


@pytest.mark.parametrize(
    ("position", "after_assignment"),
    [(None, False), (1, False), (5, False), (1, True)],
    ids=["missing", "expired", "ahead", "expired-while-reading"],
)
def test_native_offset_error_is_visible_before_faststream_filter(
    kafka: str,
    position: int | None,
    after_assignment: bool,
) -> None:
    topic = _create_topic(kafka)
    consumer = _consumer(kafka, str(uuid4()))
    partitions = [TopicPartition(topic, index) for index in (0, 1)]
    initial = [TopicPartition(topic, 1, 0)]

    if position is not None:
        initial.append(TopicPartition(topic, 0, position))

    def assign(client: Consumer, assigned: list[TopicPartition]) -> None:
        if after_assignment:
            client.assign(client.committed(assigned, timeout=5))
            client.pause([partitions[0]])

    try:
        consumer.commit(offsets=initial, asynchronous=False)

        if position == 1 and not after_assignment:
            advance_start(kafka, topic, 2)

        consumer.subscribe([topic], on_assign=assign)
        seen: set[int] = set()
        deadline = monotonic() + 15

        while len(seen) < 2 and monotonic() < deadline:
            record = consumer.poll(0.25)
            if record is None:
                continue

            partition = record.partition()
            assert record.topic() == topic
            assert partition in (0, 1)

            if partition == 0:
                error = record.error()
                assert error is not None
                assert error.code() == KafkaError._AUTO_OFFSET_RESET
                assert record.offset() == position
                assert check_msg_error(record) is None

            else:
                assert record.error() is None
                assert record.value() == b"available"
                consumer.commit(message=record, asynchronous=False)

                if after_assignment:
                    advance_start(kafka, topic, 2)
                    consumer.resume([partitions[0]])

            seen.add(partition)

        assert seen == {0, 1}
        saved = consumer.committed(partitions, timeout=5)
        assert saved[0].offset == (OFFSET_INVALID if position is None else position)
        assert saved[1].offset == 1

    finally:
        consumer.close()
