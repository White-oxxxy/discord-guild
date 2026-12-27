import pytest

from tests.factories.stable_blocks import block_start


@pytest.mark.parametrize(
    ("position", "start"), [(1, 1), (32, 1), (33, 33), (2**64 - 1, 2**64 - 31)]
)
def test_block_start(position: int, start: int) -> None:
    assert block_start(position) == start


@pytest.mark.parametrize(
    ("position", "size", "start"),
    [
        (1, 1, 1),
        (77, 7, 71),
        (78, 7, 78),
        (64, 64, 1),
        (65, 64, 65),
        (2**64 - 1, 128, 2**64 - 127),
    ],
)
def test_block_start_with_different_sizes(position: int, size: int, start: int) -> None:
    assert block_start(position, size) == start


@pytest.mark.parametrize("size", [0, -1, True])
def test_invalid_block_size(size: int) -> None:
    with pytest.raises(AssertionError, match="Invalid block size"):
        block_start(1, size)
