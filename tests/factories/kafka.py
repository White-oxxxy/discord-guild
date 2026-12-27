from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient


def set_group_positions(
    kafka: str,
    group: str,
    positions: list[TopicPartition],
) -> None:
    admin = AdminClient({"bootstrap.servers": kafka})
    request = ConsumerGroupTopicPartitions(group, positions)
    result = admin.alter_consumer_group_offsets([request])[group].result(timeout=10)

    assert result.topic_partitions
    assert all(item.error is None for item in result.topic_partitions)
    assert set(result.topic_partitions) == set(positions)


def advance_start(kafka: str, topic: str, offset: int) -> None:
    admin = AdminClient({"bootstrap.servers": kafka})
    boundary = TopicPartition(topic, 0, offset)
    deleted = admin.delete_records([boundary])[boundary].result(timeout=10)

    assert deleted.low_watermark == offset
