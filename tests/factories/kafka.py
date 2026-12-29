from time import monotonic, sleep

from confluent_kafka import (
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    TopicCollection,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient
from confluent_kafka.admin._listoffsets import OffsetSpec
from discord_python_common.kafka import topic_id_from_bits


def ready_topic_ids(
    admin: AdminClient,
    names: list[str],
    partitions: int,
) -> dict[str, str]:
    deadline = monotonic() + 10
    earliest = OffsetSpec.earliest()
    assert earliest is not None

    offsets: dict[TopicPartition, OffsetSpec] = {
        TopicPartition(name, index): earliest
        for name in names
        for index in range(partitions)
    }

    def remaining() -> float:
        timeout = deadline - monotonic()

        if timeout <= 0:
            message = f"Kafka partitions did not become ready for {names}"
            raise TimeoutError(message)

        return timeout

    while True:
        try:
            topics = admin.describe_topics(
                TopicCollection(names), request_timeout=remaining()
            )
            identities = {}

            for name in names:
                identity = topics[name].result(timeout=remaining()).topic_id
                identities[name] = topic_id_from_bits(
                    identity.get_most_significant_bits(),
                    identity.get_least_significant_bits(),
                )

            starts = admin.list_offsets(offsets, request_timeout=remaining())

            for partition in offsets:
                start = starts[partition].result(timeout=remaining())
                assert start.offset >= 0

            return identities

        except KafkaException as error:
            if error.args[0].code() not in (
                KafkaError.UNKNOWN_TOPIC_OR_PART,
                KafkaError.LEADER_NOT_AVAILABLE,
                KafkaError.NOT_LEADER_FOR_PARTITION,
            ):
                raise

            sleep(min(0.1, remaining()))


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
