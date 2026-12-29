import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import aclosing, asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from uuid import uuid4

from aiokafka import TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from taskiq import TaskiqMessage

from src.infra.adapters.taskiq.broker import TaskiqKafkaBroker
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings


@dataclass(
    slots=True,
    kw_only=True,
)
class SignalGroup:
    sender: TaskiqKafkaBroker
    workers: list[TaskiqKafkaBroker]
    topic: str
    control: str
    partitions: int

    async def scale_down(self, replicas: int) -> None:
        assert 0 < replicas < len(self.workers)

        async with asyncio.TaskGroup() as shutdown:
            for worker in self.workers[replicas:]:
                shutdown.create_task(worker.shutdown())

        del self.workers[replicas:]
        await self.wait_for_assignment()

    async def wait_for_assignment(self) -> None:
        expected = {TopicPartition(self.topic, i) for i in range(self.partitions)}
        expected.add(TopicPartition(self.control, 0))

        async with asyncio.timeout(30):
            while True:
                consumers = [worker._consumer for worker in self.workers]
                assigned = [
                    partition
                    for consumer in consumers
                    if consumer is not None
                    for partition in consumer.assignment()
                ]
                if len(assigned) == len(expected) and set(assigned) == expected:
                    for consumer in consumers:
                        assert consumer is not None
                        for partition in consumer.assignment():
                            await consumer.position(partition)
                    return

                await asyncio.sleep(0.05)

    async def send(self, topic: str, partitions: tuple[int | None, ...]) -> list[str]:
        producer = self.sender._producer
        assert producer is not None
        ids = []

        for slot, partition in enumerate(partitions):
            message = self.sender.formatter.dumps(
                TaskiqMessage(
                    task_id=str(uuid4()),
                    task_name="guild.projection.test",
                    labels={
                        "kafka_topic": topic,
                        "created_at": datetime.now(UTC).isoformat(),
                        "slot": slot,
                        "width": len(partitions),
                    },
                    args=[],
                    kwargs={},
                )
            )

            if partition is None:
                await self.sender.kick(message)
            else:
                await producer.send_and_wait(
                    topic, value=message.message, partition=partition
                )

            ids.append(message.task_id)

        return ids

    async def receive(
        self,
        ids: list[str],
        handle: Callable[[int, TaskiqMessage], Awaitable[None]] | None = None,
    ) -> list[int]:
        received: dict[str, int] = {}
        complete = asyncio.Event()
        expected = set(ids)

        async def listen(index: int, worker: TaskiqKafkaBroker) -> None:
            async with aclosing(worker.listen()) as messages:
                async for raw in messages:
                    message = worker.formatter.loads(raw)

                    if message.task_id not in expected:
                        continue

                    assert message.task_name == "guild.projection.test"
                    assert message.task_id not in received

                    if handle is not None:
                        await handle(index, message)

                    received[message.task_id] = index

                    if len(received) == len(ids):
                        complete.set()
                        return

        async with asyncio.timeout(20), asyncio.TaskGroup() as group:
            listeners = [
                group.create_task(listen(index, worker))
                for index, worker in enumerate(self.workers)
            ]
            await complete.wait()
            for task in listeners:
                task.cancel()

        return [received[identity] for identity in ids]


@asynccontextmanager
async def signal_group(
    settings: TaskiqKafkaSettings, *, partitions: int, replicas: int
) -> AsyncIterator[SignalGroup]:
    topic = f"{settings.group_id}.projection"
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.bootstrap_servers[0])

    try:
        await admin.start()
        await admin.create_topics([NewTopic(topic, partitions, 1)])
    finally:
        await admin.close()

    factory = TaskiqKafkaBrokerFactory(
        _settings=replace(settings, reassessment_topic=topic)
    )
    sender = factory.create()
    workers = [factory.create() for _ in range(replicas)]
    for worker in workers:
        worker.is_worker_process = True

    group = SignalGroup(
        sender=sender,
        workers=workers,
        topic=topic,
        control=settings.reevaluation_topic,
        partitions=partitions,
    )

    try:
        async with asyncio.timeout(45), asyncio.TaskGroup() as startup:
            for broker in (sender, *workers):
                startup.create_task(broker.startup())

        await group.wait_for_assignment()
        yield group
    finally:
        async with asyncio.TaskGroup() as shutdown:
            for broker in (sender, *workers):
                shutdown.create_task(broker.shutdown())
