import asyncio
from builtins import anext
from dataclasses import replace
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, TopicPartition
from taskiq import BrokerMessage
from taskiq.receiver import Receiver

from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings


async def test_review_signals_commit_before_execution(
    kafka: str, signal_settings: TaskiqKafkaSettings
) -> None:
    group = signal_settings.group_id
    topics = (signal_settings.reassessment_topic, signal_settings.reevaluation_topic)
    factory = TaskiqKafkaBrokerFactory(_settings=signal_settings)
    scheduler = factory.create()
    worker = factory.create()
    worker.is_worker_process = True
    received: list[str] = []

    @worker.task(task_name="reassessment")
    async def reassess() -> None:
        received.append("reassessment")

    @worker.task(task_name="reevaluation")
    async def reevaluate() -> None:
        received.append("reevaluation")

    tasks = (
        scheduler.register_task(
            reassess.original_func, task_name="reassessment", kafka_topic=topics[0]
        ),
        scheduler.register_task(
            reevaluate.original_func, task_name="reevaluation", kafka_topic=topics[1]
        ),
    )
    offsets = AIOKafkaConsumer(bootstrap_servers=kafka, group_id=group)

    try:
        await scheduler.startup()
        await worker.startup()
        await offsets.start()
        receiver = Receiver(worker, max_async_tasks=1)
        messages = worker.listen()

        async with asyncio.timeout(30):
            consumer = worker._consumer
            assert consumer is not None

            for topic, task in zip(topics, tasks, strict=True):
                partition = TopicPartition(topic, 0)
                assert await consumer.position(partition) == 0

                await task.kiq()
                message = await anext(messages)

                while await offsets.committed(partition) != 1:
                    await asyncio.sleep(0.1)

                assert task.task_name not in received
                await receiver.callback(message)

        assert received == ["reassessment", "reevaluation"]

    finally:
        await offsets.stop()
        await worker.shutdown()
        await scheduler.shutdown()


async def test_worker_resumes_group_offset(
    signal_settings: TaskiqKafkaSettings,
) -> None:
    settings = replace(signal_settings, auto_offset_reset="earliest")
    factory = TaskiqKafkaBrokerFactory(_settings=settings)
    scheduler = factory.create()
    worker = factory.create()
    worker.is_worker_process = True

    other = TaskiqKafkaBrokerFactory(
        _settings=replace(settings, group_id=f"other-{uuid4()}")
    ).create()
    other.is_worker_process = True

    try:
        async with asyncio.timeout(30):
            await scheduler.startup()

            for task_id in ("first", "second"):
                await scheduler.kick(
                    BrokerMessage(
                        task_id=task_id,
                        task_name="review",
                        message=task_id.encode(),
                        labels={"kafka_topic": settings.reassessment_topic},
                    )
                )
                await worker.startup()
                assert await anext(worker.listen()) == task_id.encode()
                await worker.shutdown()

            await other.startup()
            assert await anext(other.listen()) == b"first"

    finally:
        await other.shutdown()
        await worker.shutdown()
        await scheduler.shutdown()


async def test_workers_share_partitions_and_take_over_after_rebalance(
    signal_settings: TaskiqKafkaSettings,
) -> None:
    settings = replace(signal_settings, auto_offset_reset="earliest")
    factory = TaskiqKafkaBrokerFactory(_settings=settings)
    scheduler = factory.create()
    first = factory.create()
    second = factory.create()
    first.is_worker_process = second.is_worker_process = True
    topics = (settings.reassessment_topic, settings.reevaluation_topic)

    async def publish(round_id: str) -> set[bytes]:
        sent: set[bytes] = set()

        for topic in topics:
            identity = f"{topic}-{round_id}"
            await scheduler.kick(
                BrokerMessage(
                    task_id=identity,
                    task_name="review",
                    message=identity.encode(),
                    labels={"kafka_topic": topic},
                )
            )
            sent.add(identity.encode())

        return sent

    try:
        async with asyncio.timeout(30):
            await scheduler.startup()
            await first.startup()
            await second.startup()
            left, right = first.listen(), second.listen()

            sent = await publish("shared")
            received = await asyncio.gather(anext(left), anext(right))
            assert set(received) == sent

            await first.shutdown()

            sent = await publish("takeover")
            assert {await anext(right), await anext(right)} == sent

    finally:
        await second.shutdown()
        await first.shutdown()
        await scheduler.shutdown()
