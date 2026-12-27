from unittest.mock import Mock

import pytest
from confluent_kafka import ConsumerGroupState, TopicPartition
from confluent_kafka.admin import AdminClient

from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.config_validator import KafkaConfigValidator
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.partitions.ownership import rejection
from src.infra.adapters.message_broker.partitions.reader import KafkaGroupReader
from src.infra.adapters.message_broker.partitions.types import KafkaPosition
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.exception import ConfigError
from tests.factories.quarantine_record import kafka_record


@pytest.mark.parametrize(
    ("committed", "next_offset", "reason"),
    [
        (None, 3, "missing"),
        (0, 3, "out_of_range"),
        (6, 3, "out_of_range"),
        (2, None, "uninitialized"),
        (3, 2, "ahead"),
        (3, 6, "truncated"),
        (1, 3, None),
        (3, 3, None),
        (5, 5, None),
    ],
)
def test_admission_checks_both_positions(
    committed: int | None, next_offset: int | None, reason: str | None
) -> None:
    position = KafkaPosition(committed=committed, earliest=1, end=5)
    checkpoint = None

    if next_offset is not None:
        checkpoint = KafkaCheckpoint(
            source=KafkaCheckpointConvertor.to_partition(kafka_record()),
            next_offset=next_offset,
            ownership_epoch=1,
        )

    assert rejection(position, checkpoint) == reason


@pytest.mark.parametrize("attempts", [0, -1, True])
def test_assignment_attempts_are_bounded(attempts: int) -> None:
    settings = KafkaSettings(
        security_protocol="PLAINTEXT",
        bootstrap_servers=("localhost:9092",),
        assignment_max_attempts=attempts,
    )

    with pytest.raises(ConfigError):
        KafkaConfigValidator.validate(settings)


@pytest.mark.parametrize("failure", ["wrong-member", "target-only", "rebalancing"])
def test_only_current_member_assignment_grants_ownership(failure: str) -> None:
    admin = Mock(spec=AdminClient)
    settings = KafkaSettings(
        security_protocol="PLAINTEXT", bootstrap_servers=("localhost:9092",)
    )
    reader = KafkaGroupReader(_factory=Mock(), _settings=settings, _routes=Mock())
    partitions = [TopicPartition("directory", 0)]
    owner = Mock(member_id="member", client_id="member")
    owner.assignment.topic_partitions = partitions
    owner.target_assignment.topic_partitions = partitions
    current = Mock(
        group_id=settings.group_id, state=ConsumerGroupState.STABLE, members=[owner]
    )
    future = Mock()
    future.result.return_value = current
    admin.describe_consumer_groups.return_value = {settings.group_id: future}

    reader._verify_group(admin, 1, "member", partitions)

    if failure == "wrong-member":
        owner.member_id = "previous"

    elif failure == "target-only":
        owner.assignment.topic_partitions = []

    else:
        current.state = ConsumerGroupState.PREPARING_REBALANCING

    with pytest.raises(KafkaTopologyMismatchException):
        reader._verify_group(admin, 1, "member", partitions)


async def test_old_grant_cannot_unlock_or_block_reassigned_partition(
    kafka_assignment: KafkaAssignment, kafka_driver: Mock
) -> None:
    key = ("directory", 0)
    partitions = [TopicPartition(*key)]
    kafka_assignment.hold(kafka_driver, partitions)
    previous = await kafka_assignment.admit(*key)
    kafka_assignment.revoke(kafka_driver, partitions)
    kafka_assignment.hold(kafka_driver, partitions)
    current = await kafka_assignment.admit(*key)
    kafka_assignment.activate(current, {key: 2})

    with pytest.raises(KafkaTopologyMismatchException):
        kafka_assignment.activate(previous, {key: 1})

    assert not kafka_assignment.block(*key, generation=previous)
    assert kafka_assignment.epoch(current, key) == 2

    kafka_assignment.revoke(kafka_driver, partitions)

    with pytest.raises(KafkaTopologyMismatchException):
        kafka_assignment.epoch(current, key)


async def test_initial_pause_failure_keeps_records_out_of_the_handler(
    kafka_assignment: KafkaAssignment, kafka_driver: Mock
) -> None:
    kafka_driver.pause.side_effect = RuntimeError()
    kafka_assignment.hold(kafka_driver, [TopicPartition("directory", 0)])

    assert kafka_assignment.pending() is None
    assert kafka_assignment.blocked("directory", 0)

    with pytest.raises(KafkaTopologyMismatchException):
        await kafka_assignment.admit("directory", 0)
