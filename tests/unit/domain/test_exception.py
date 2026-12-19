from dataclasses import is_dataclass
from inspect import isabstract

import pytest

from src.domain.aggregates.coverage.exception import (
    GuildHistoryCoverageAggregateException,
    InvalidGapTransitionException,
)
from src.domain.aggregates.exception import AggregateException
from src.domain.aggregates.member.exception import (
    GuildMemberAggregateException,
    InvalidRoleChangeException,
)
from src.domain.aggregates.profile.exception import (
    DiscordProfileAggregateException,
    InvalidProfileEventException,
)
from src.domain.aggregates.role.exception import (
    GuildRoleAggregateException,
    InvalidRoleEventException,
)
from src.domain.entities.exception import EntityException
from src.domain.event_store.exception import (
    EventStoreException,
    OptimisticLockException,
)
from src.domain.exception import DomainException
from src.domain.values.coverage.exception import (
    GuildHistoryCoverageValueException,
    InvalidGapIntervalException,
)
from src.domain.values.exception import ValueObjectException
from src.domain.values.guild_role.exception import (
    GuildRoleValueException,
    InvalidRoleDetailsException,
)
from src.domain.values.member.exception import (
    GuildMemberValueException,
    InvalidMemberRolesException,
)
from src.domain.values.profile.exception import (
    InvalidProfileFieldsException,
    ProfileValueException,
)
from src.exception import AppException


def test_exception_roots() -> None:
    assert isabstract(AppException)
    assert issubclass(DomainException, AppException)
    assert isabstract(DomainException)

    for branch in (AggregateException, EntityException, ValueObjectException):
        assert isabstract(branch)
        assert issubclass(branch, DomainException)

    assert not issubclass(ValueObjectException, ValueError)


@pytest.mark.parametrize(
    ("error", "module", "branch"),
    [
        (
            OptimisticLockException(),
            EventStoreException,
            DomainException,
        ),
        (
            InvalidProfileEventException(),
            DiscordProfileAggregateException,
            AggregateException,
        ),
        (
            InvalidProfileFieldsException(),
            ProfileValueException,
            ValueObjectException,
        ),
        (
            InvalidRoleEventException(),
            GuildRoleAggregateException,
            AggregateException,
        ),
        (
            InvalidRoleDetailsException(),
            GuildRoleValueException,
            ValueObjectException,
        ),
        (
            InvalidRoleChangeException(),
            GuildMemberAggregateException,
            AggregateException,
        ),
        (
            InvalidGapTransitionException(),
            GuildHistoryCoverageAggregateException,
            AggregateException,
        ),
        (
            InvalidMemberRolesException(),
            GuildMemberValueException,
            ValueObjectException,
        ),
        (
            InvalidGapIntervalException(),
            GuildHistoryCoverageValueException,
            ValueObjectException,
        ),
    ],
)
def test_module_exception(
    error: DomainException,
    module: type[DomainException],
    branch: type[DomainException],
) -> None:
    assert isabstract(module)
    assert issubclass(module, branch)
    assert is_dataclass(error)
    assert error.message.strip()

    with pytest.raises(module) as caught:
        raise error

    assert caught.value is error
    assert isinstance(caught.value, AppException)
