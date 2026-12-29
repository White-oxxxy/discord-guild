from collections import Counter
from itertools import batched

from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from tests.factories.projection_signals import ProjectionSignalPlan
from tests.factories.taskiq_group import signal_group


async def test_signal_distribution(signal_settings: TaskiqKafkaSettings) -> None:
    partitions = 4
    rounds = 32
    plan = ProjectionSignalPlan(partitions=partitions, limit=partitions)

    async with signal_group(
        signal_settings, partitions=partitions, replicas=4
    ) as group:
        control = await group.send(group.control, (None,) * partitions)
        assert len(set(await group.receive(control))) == 1

        random_ids = await group.send(group.topic, (None,) * (partitions * rounds))
        random_workers = await group.receive(random_ids)
        coverage = Counter(len(set(row)) for row in batched(random_workers, partitions))
        assert sum(coverage.values()) == rounds
        print(f"unkeyed_workers_per_round={dict(sorted(coverage.items()))}")

        plan.committed(["11", "22", "33", "44"])
        full = plan.take()
        targeted = await group.send(group.topic, full * rounds)
        workers = await group.receive(targeted)
        for row in batched(workers, partitions):
            assert set(row) == set(range(4))

        plan.committed(["11", "11"])
        plan.committed(["22"])
        small = await group.send(group.topic, plan.take())
        assert len(set(await group.receive(small))) == 2

        await group.scale_down(3)
        takeover = await group.send(group.topic, full)

        assert set(await group.receive(takeover)) == set(range(3))
