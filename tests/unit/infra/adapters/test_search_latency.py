from unittest.mock import patch

from tests.factories.search_latency import overlap_ms, simultaneous_pauses
from tests.fixtures.search_latency import SearchTiming, page_started, timing


def test_pauses_count_only_shared_time() -> None:
    left = [(1.0, 4.0), (5.0, 6.0), (8.0, 10.0)]
    right = [(0.0, 1.0), (2.0, 3.0), (3.5, 5.5), (6.0, 8.0)]

    expected = [(2.0, 3.0), (3.5, 4.0), (5.0, 5.5)]
    assert simultaneous_pauses(left, right) == expected
    assert simultaneous_pauses(right, left) == expected
    assert simultaneous_pauses(left, []) == []


def test_only_first_page_after_miss_records_gap() -> None:
    sample = SearchTiming(missed_at=1.0, commit=3.0, checkout=2.0)
    with (
        timing.set(sample),
        patch("tests.fixtures.search_latency.monotonic", return_value=1.125),
    ):
        page_started()
        page_started()

    assert sample.gaps == [[125.0, 3.0, 2.0]]
    assert timing.get() is None


def test_worker_time_is_clipped_to_delivery_wait() -> None:
    intervals = [(0.0, 1.25), (1.0, 3.0), (4.0, 5.0)]
    assert overlap_ms(intervals, 1.0, 2.0) == 1250
    assert overlap_ms(intervals, 3.0, 4.0) == 0
