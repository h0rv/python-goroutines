import inspect
from collections.abc import Awaitable

import pytest
import tonio.colored as t

import goroutines as go

pytestmark = pytest.mark.tonio


@pytest.mark.parametrize("size", [0, 1])
async def test_cancel_during_cleanup_delivers_committed_receive(size: int) -> None:
    items = go.Chan[int](size)
    results: list[tuple[int, int]] = []
    errors: list[BaseException] = []

    async def loser() -> int:
        try:
            await items.send(42)
            await t.Event().wait(2)
            return -1
        finally:
            # The receiver has taken 42 and is waiting for this job to finish.
            scope.cancel()

    async def receive() -> None:
        results.append(await go.select(items.recv(), loser(), timeout=1))
        await t.yield_now()
        raise AssertionError("cancellation did not survive cleanup")

    async with t.scope(immediate=True) as scope:
        scope.spawn(receive(), on_error=errors.append)
    assert not errors
    assert results == [(0, 42)]
    items.close()
    assert [item async for item in items] == []


@pytest.mark.parametrize("closed", [False, True])
async def test_nested_select_joins_children_before_propagating_failure(
    closed: bool,
) -> None:
    started = go.Chan[None]()
    cleaned: list[str] = []

    async def child(name: str) -> None:
        try:
            await started.send(None)
            await t.Event().wait(3)
        finally:
            cleaned.append(name)

    async def nested() -> None:
        try:
            await go.select(child("a"), child("b"), timeout=2)
        finally:
            cleaned.append("nested")

    task = go.spawn(nested)
    for _ in range(2):
        await go.select(started.recv(), timeout=1)
    if closed:
        started.close()
    with pytest.raises(go.ChannelClosed if closed else TimeoutError):
        await go.select(task, started.recv(), timeout=0)
    assert cleaned[-1] == "nested"
    assert sorted(cleaned[:-1]) == ["a", "b"]


@pytest.mark.parametrize("cancel_parent", [False, True])
async def test_unstarted_nested_select_joins_handles_and_closes_coroutines(
    monkeypatch: pytest.MonkeyPatch, cancel_parent: bool
) -> None:
    started = t.Event()
    stopped = t.Event()

    async def running() -> int:
        try:
            started.set()
            await t.Event().wait(2)
            return -1
        finally:
            stopped.set()

    async def fresh() -> int:
        raise AssertionError("the losing select must not start this case")

    child = go.spawn(running)
    await started.wait(1)
    assert started.is_set()
    original = go.Handle._run

    async def cancelled[T](self: go.Handle[T], work: Awaitable[T]) -> None:
        # Force the ordering where abort beats the first resume on another worker.
        self._checkpoint.abort()
        if cancel_parent:
            scope.cancel()
        await original(self, work)

    monkeypatch.setattr(go.Handle, "_run", cancelled)
    items = go.Chan[object](1)
    if not cancel_parent:
        await items.send(42)
    pending = fresh()
    results: list[tuple[int, object]] = []
    errors: list[BaseException] = []

    async def race() -> None:
        nested = go.select(go.select(child, pending))
        results.append(await go.select(items.recv(), nested, timeout=1))

    try:
        async with t.scope(immediate=True) as scope:
            scope.spawn(race(), on_error=errors.append)
        assert not errors
        assert results == ([] if cancel_parent else [(0, 42)])
        assert stopped.is_set() and child._done.is_set()
        assert inspect.getcoroutinestate(pending) == inspect.CORO_CLOSED
        with pytest.raises(t.exceptions.CancelledError):
            await child
    finally:
        pending.close()
        child._checkpoint.abort()
        await child._done.wait(1)


async def test_aborted_spawn_of_unstarted_select_joins_all_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = t.Event()
    stopped = t.Event()

    async def running() -> int:
        try:
            started.set()
            await t.Event().wait(2)
            return 0
        finally:
            stopped.set()

    child = go.spawn(running)
    await started.wait(1)
    assert started.is_set()
    original = go.Handle._run

    async def cancelled[T](self: go.Handle[T], work: Awaitable[T]) -> None:
        self._checkpoint.abort()
        await original(self, work)

    monkeypatch.setattr(go.Handle, "_run", cancelled)
    pending = running()
    nested = go.select(child, pending)
    try:
        with pytest.raises(t.exceptions.CancelledError):
            await go.spawn(go.select(nested))
        assert stopped.is_set() and child._done.is_set()
        assert inspect.getcoroutinestate(pending) == inspect.CORO_CLOSED
        assert inspect.getcoroutinestate(nested) == inspect.CORO_CLOSED
    finally:
        pending.close()
        nested.close()
        child._checkpoint.abort()
        await child._done.wait(1)


async def test_failed_parent_setup_closes_nested_and_remaining_cases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def reject[T](self: go.Handle[T], work: Awaitable[T]) -> None:
        raise ValueError("rejected")

    monkeypatch.setattr(go.Handle, "__init__", reject)
    items = go.Chan[int]()
    pending = items.send(1)
    nested = go.select(pending)
    remaining = items.send(2)
    with pytest.raises(ValueError, match="rejected"):
        await go.select(nested, remaining)
    for case in (pending, nested, remaining):
        assert inspect.getcoroutinestate(case) == inspect.CORO_CLOSED


async def test_nested_select_runs_as_a_case_or_spawned_job() -> None:
    items = go.Chan[int]()
    for n in range(3):
        await items.send(n)
    assert await go.select(go.select(items.recv())) == (0, (0, 0))
    assert await go.spawn(go.select(items.recv())) == (0, 1)
    assert await go.spawn(go.select, items.recv()) == (0, 2)


async def test_finished_handle_error_wins_tie_without_removing_message() -> None:
    error = ValueError("failed")

    async def fail() -> int:
        raise error

    items = go.Chan[int](1)
    await items.send(7)
    failed = go.spawn(fail)
    await failed._done.wait(1)
    assert failed._done.is_set()
    with pytest.raises(ValueError) as raised:
        await go.select(failed, items.recv(), timeout=0)
    assert raised.value is error
    with pytest.raises(RuntimeError, match="already joined"):
        await go.select(failed, items.recv(), timeout=0)
    assert await go.select(items.recv(), timeout=0) == (0, 7)


@pytest.mark.parametrize("size", [0, 8])
async def test_competing_selectors_after_cancellation(size: int) -> None:
    channels = go.Chan[int](size), go.Chan[int](size)
    started = go.Chan[None]()

    async def receive() -> tuple[int, int]:
        await started.send(None)
        return await go.select(*(ch.recv() for ch in channels), timeout=2)

    tasks = [go.spawn(receive) for _ in range(32)]
    for _ in tasks:
        await go.select(started.recv(), timeout=1)
    with pytest.raises(TimeoutError):
        await go.select(*tasks[::2], timeout=0)
    for value in range(16):
        await channels[value % 2].send(value)
    results = [await task for task in tasks[1::2]]
    assert sorted(results) == sorted((n % 2, n) for n in range(16))
