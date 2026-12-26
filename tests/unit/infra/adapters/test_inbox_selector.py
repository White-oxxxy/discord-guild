import asyncio
from dataclasses import replace

import pytest

from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.infra.adapters.inbox_outbox.config.validator import InboxConfigValidator
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InvalidInboxCandidateBatchException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.exception import ConfigError
from tests.factories.inbox_selector import batch, make_selector
from tests.ioc.database import SessionContextProvider, inbox_settings


@pytest.mark.parametrize(
    ("name", "maximum"),
    [
        ("connection_setup_timeout_seconds", 60),
        ("query_timeout_delay_ms", 60000),
        ("candidate_batch_size", 64),
        ("candidate_statement_timeout_ms", 60000),
        ("candidate_scan_budget_ms", 60000),
        ("candidate_retry_interval_ms", 60000),
        ("candidate_ttl_ms", 60000),
        ("max_candidate_rounds", 8),
        ("max_consecutive_claims", 64),
        ("max_candidate_batches", 32),
    ],
)
def test_config_limits(name: str, maximum: int) -> None:
    for value in (1, maximum):
        InboxConfigValidator.validate(replace(inbox_settings(), **{name: value}))

    for value in (0, -1, True, maximum + 1):
        with pytest.raises(ConfigError, match=name):
            InboxConfigValidator.validate(replace(inbox_settings(), **{name: value}))


def test_rejects_overflow_without_eviction() -> None:
    selector = make_selector()

    for invalid in (batch(17), batch(1, subscription=InboxSubscription.EVIDENCE)):
        with pytest.raises(InvalidInboxCandidateBatchException):
            selector.load(invalid)

    assert not selector.buffer
    page = batch(16)
    selector.load(page)

    with pytest.raises(InvalidInboxCandidateBatchException):
        selector.load(batch(1, 99))

    assert len(selector.buffer) == 16
    assert selector.first() == page.heads[0]


def test_expiration_during_commit_preserves_only_checked_position() -> None:
    now = 0.0
    selector = make_selector(clock=lambda: now)
    page = batch(16)
    selector.load(page)
    now = 0.75
    selector.finish(page.heads[0][0], processed=True)
    assert selector.first() == page.heads[1]

    now = 1.0
    selector.finish(page.heads[1][0], processed=True)
    assert selector.first() is None
    assert selector.cursor is not None
    assert selector.cursor.after == page.heads[1][0]
    assert selector.processed == 0


@pytest.mark.parametrize(("size", "rounds"), [(1, 4), (2, 2), (16, 4), (16, 8)])
def test_rotation_has_a_finite_budget(size: int, rounds: int) -> None:
    selector = make_selector(rounds=rounds)
    page = batch(size)
    selector.load(page)

    for head in page.heads * (8 if size == 1 else rounds):
        assert selector.first() == head
        assert len(selector.buffer) == size
        selector.finish(head[0], processed=True)

    assert selector.first() is None
    assert selector.processed == 0
    assert selector.cursor is None


async def test_container_releases_nonempty_selectors() -> None:
    async with create_container(SessionContextProvider()) as app:
        selectors = await app.get(InboxSelectors)
        assert selectors is await app.get(InboxSelectors)
        assert selectors.command.buffer is not selectors.evidence.buffer

        for selector in (selectors.command, selectors.evidence):
            page = batch(2, subscription=selector.subscription)
            selector.load(page)
            selector.finish(page.heads[0][0], processed=True)
            assert selector.cursor is not None
            assert selector.processed == 1
            selector.blocked = page.heads[0][1]

    for selector in (selectors.command, selectors.evidence):
        assert selector.cursor is None
        assert selector.blocked is None
        assert selector.processed == 0
        assert not selector.buffer


async def test_selection_creates_no_tasks_or_timers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    selector = make_selector()
    loop = asyncio.get_running_loop()

    def unexpected(*args: object, **kwargs: object) -> None:
        pytest.fail("Candidate selection scheduled background work")

    with monkeypatch.context() as patch:
        patch.setattr(loop, "call_at", unexpected)
        patch.setattr(loop, "call_later", unexpected)
        patch.setattr(loop, "create_task", unexpected)

        for i in range(100):
            selector.load(batch(16, 16 * i))

            while (head := selector.first()) is not None:
                selector.finish(head[0], processed=False)
