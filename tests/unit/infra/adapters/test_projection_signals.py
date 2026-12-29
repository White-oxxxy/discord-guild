from tests.factories.projection_signals import ProjectionSignalPlan, preferred_order


def test_signal_count_uses_distinct_guilds_and_rotates() -> None:
    plan = ProjectionSignalPlan(partitions=4, limit=3)

    assert plan.take() == ()
    assert plan.heartbeat() == (0,)

    plan.committed(["11"] * 100)
    assert plan.take() == (1,)

    plan.committed(["11"])
    plan.committed(["11", "22"])
    assert plan.take() == (2, 3)

    plan.committed(["11", "22", "33", "44"])
    assert plan.take() == (0, 1, 2)
    plan.committed(["11", "22", "33"])
    assert plan.take() == (3, 0, 1)
    assert not plan.pending


def test_signal_plan_stops_at_partition_count() -> None:
    plan = ProjectionSignalPlan(partitions=2, limit=10)
    keys = iter(("11", "22", "33"))

    plan.committed(keys)
    plan.committed(keys)
    assert next(keys) == "33"
    assert plan.heartbeat() == (0,)
    assert plan.take() == (1, 0)
    assert plan.take() == ()


def test_same_page_has_distinct_starts_without_excluding_guilds() -> None:
    keys = [str(index) for index in range(16)]
    orders = [preferred_order(keys, slot, 4) for slot in range(4)]

    assert [key for order in orders for key in order[:4]] == keys
    assert all(set(order) == set(keys) for order in orders)
    assert preferred_order([], 3, 4) == []
    assert preferred_order(["11"], 3, 4) == ["11"]


def test_windows_cover_even_and_uneven_pages_once() -> None:
    for size in range(1, 17):
        keys = [str(index) for index in range(size)]

        for width in range(1, min(size, 4) + 1):
            windows = [
                preferred_order(keys, slot, width, bounded=True)
                for slot in range(width)
            ]
            assert [key for window in windows for key in window] == keys


def test_late_signal_can_still_work_when_the_page_shrinks() -> None:
    for slot in range(4):
        assert preferred_order(["11"], slot, 4, bounded=True) == ["11"]
        assert preferred_order([], slot, 4, bounded=True) == []
