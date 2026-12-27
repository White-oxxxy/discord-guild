from unittest.mock import Mock

import pytest
from asyncpg import SerializationError
from sqlalchemy.exc import DBAPIError

from tests.factories.inventory_pages import expired_cut


@pytest.mark.parametrize(
    "error",
    [
        DBAPIError(None, None, Mock(sqlstate="XXUUU")),
        DBAPIError(
            None, None, SerializationError("must be after replica GC threshold")
        ),
        DBAPIError(None, None, ConnectionError()),
    ],
)
def test_unrelated_failures_are_not_expired_cuts(error: DBAPIError) -> None:
    assert not expired_cut(error)
