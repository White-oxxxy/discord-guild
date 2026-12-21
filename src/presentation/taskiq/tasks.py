from dishka.integrations.taskiq import FromDishka, inject
from taskiq import AsyncBroker, TaskiqMessage

from src.infra.adapters.event_store.processor import (
    MemberReassessmentProcessor,
    MemberReevaluationProcessor,
)
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.presentation.taskiq.batch import ReviewBatch


def register_tasks(
    broker: AsyncBroker,
    settings: TaskiqKafkaSettings,
    *,
    interval_seconds: int | None = None,
) -> None:
    @inject(patch_module=True)
    async def reassess(
        message: FromDishka[TaskiqMessage],
        batch: FromDishka[ReviewBatch],
    ) -> None:
        await batch.run(MemberReassessmentProcessor, message.labels.get("created_at"))

    @inject(patch_module=True)
    async def reevaluate(
        message: FromDishka[TaskiqMessage],
        batch: FromDishka[ReviewBatch],
    ) -> None:
        await batch.run(MemberReevaluationProcessor, message.labels.get("created_at"))

    for name, task, topic in (
        ("guild.reassessment", reassess, settings.reassessment_topic),
        ("guild.reevaluation", reevaluate, settings.reevaluation_topic),
    ):
        schedule = []

        if interval_seconds is not None:
            schedule.append({"schedule_id": name, "interval": interval_seconds})

        broker.register_task(task, task_name=name, kafka_topic=topic, schedule=schedule)
