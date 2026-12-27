import asyncio
from dataclasses import dataclass

from confluent_kafka import (
    OFFSET_INVALID,
    ConsumerGroupState,
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    TopicCollection,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient
from confluent_kafka.admin._listoffsets import OffsetSpec

from src.infra.adapters.message_broker.exception import (
    KafkaMetadataUnavailableException,
    KafkaTopologyMismatchException,
)
from src.infra.adapters.message_broker.factory import KafkaAdminFactory
from src.infra.adapters.message_broker.partitions.types import (
    KafkaPosition,
    PartitionKey,
)
from src.infra.adapters.message_broker.settings import KafkaSettings
from src.infra.adapters.message_broker.topology import KafkaRoutes


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaGroupReader:
    _factory: KafkaAdminFactory
    _settings: KafkaSettings
    _routes: KafkaRoutes

    async def positions(
        self,
        *,
        member: str | None = None,
        keys: tuple[PartitionKey, ...] = (),
        diagnostic: bool = False,
    ) -> dict[PartitionKey, KafkaPosition]:
        if diagnostic and member is not None:
            raise KafkaTopologyMismatchException()

        try:
            return await asyncio.to_thread(self._read, member, keys, diagnostic)

        except (KafkaException, TimeoutError) as error:
            raise KafkaMetadataUnavailableException() from error

    def _read(
        self, member: str | None, keys: tuple[PartitionKey, ...], diagnostic: bool
    ) -> dict[PartitionKey, KafkaPosition]:
        admin = self._factory.create()
        timeout = self._settings.metadata_timeout_ms / 1000
        cluster = admin.describe_cluster(request_timeout=timeout)

        if cluster.result(timeout=timeout).cluster_id != self._routes.cluster_id:
            raise KafkaTopologyMismatchException()

        if member is None:
            keys = self._all_partitions(admin, timeout)

        if not keys:
            raise KafkaTopologyMismatchException()

        partitions = [TopicPartition(*key) for key in keys]

        try:
            committed = self._committed(admin, partitions, timeout)

        except KafkaException as error:
            if not diagnostic or error.args[0].code() != KafkaError.GROUP_ID_NOT_FOUND:
                raise

            committed = dict.fromkeys(keys)

        earliest = OffsetSpec.earliest()
        latest = OffsetSpec.latest()

        if earliest is None or latest is None:
            raise KafkaMetadataUnavailableException()

        starts = admin.list_offsets(
            {p: earliest for p in partitions}, request_timeout=timeout
        )
        ends = admin.list_offsets(
            {p: latest for p in partitions}, request_timeout=timeout
        )
        positions = {
            key: KafkaPosition(
                committed=committed[key],
                earliest=starts[p].result(timeout=timeout).offset,
                end=ends[p].result(timeout=timeout).offset,
            )
            for key, p in zip(keys, partitions, strict=True)
        }

        try:
            self._verify_group(
                admin,
                timeout,
                member,
                partitions,
                diagnostic=diagnostic
                and all(offset is None for offset in committed.values()),
            )

        except KafkaException as error:
            if not diagnostic or error.args[0].code() != KafkaError.GROUP_ID_NOT_FOUND:
                raise

            if any(value is not None for value in committed.values()):
                raise KafkaTopologyMismatchException() from error

        return positions

    def _committed(
        self, admin: AdminClient, partitions: list[TopicPartition], timeout: float
    ) -> dict[PartitionKey, int | None]:
        group = self._settings.group_id
        request = ConsumerGroupTopicPartitions(group, partitions)
        offsets = admin.list_consumer_group_offsets(
            [request], require_stable=True, request_timeout=timeout
        )[group].result(timeout=timeout)

        committed: dict[PartitionKey, int | None] = {}

        if offsets.group_id != group:
            raise KafkaTopologyMismatchException()

        for item in offsets.topic_partitions or ():
            key = (item.topic, item.partition)

            if item.error is not None or key in committed:
                raise KafkaMetadataUnavailableException()

            if item.offset < 0 and item.offset != OFFSET_INVALID:
                raise KafkaMetadataUnavailableException()

            committed[key] = None if item.offset == OFFSET_INVALID else item.offset

        if set(committed) != {(p.topic, p.partition) for p in partitions}:
            raise KafkaMetadataUnavailableException()

        return committed

    def _all_partitions(
        self, admin: AdminClient, timeout: float
    ) -> tuple[PartitionKey, ...]:
        topics = admin.describe_topics(
            TopicCollection(list(self._routes.topics)), request_timeout=timeout
        )

        return tuple(
            (topic, item.id)
            for topic in self._routes.topics
            for item in topics[topic].result(timeout=timeout).partitions
        )

    def _verify_group(
        self,
        admin: AdminClient,
        timeout: float,
        member: str | None,
        partitions: list[TopicPartition],
        *,
        diagnostic: bool = False,
    ) -> None:
        group = self._settings.group_id
        current = admin.describe_consumer_groups([group], request_timeout=timeout)[
            group
        ].result(timeout=timeout)

        if current.group_id != group:
            raise KafkaTopologyMismatchException()

        if member is None:
            if (
                diagnostic
                and current.state == ConsumerGroupState.DEAD
                and not current.members
            ):
                return

            if current.state != ConsumerGroupState.EMPTY or current.members:
                raise KafkaTopologyMismatchException()

            return

        if not member or current.state != ConsumerGroupState.STABLE:
            raise KafkaTopologyMismatchException()

        for owner in current.members:
            if owner.member_id == member and set(
                owner.assignment.topic_partitions
            ) == set(partitions):
                return

        raise KafkaTopologyMismatchException()
