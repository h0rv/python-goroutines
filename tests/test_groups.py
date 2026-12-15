import asyncio
import gc
import inspect
import weakref
from collections.abc import Callable, Coroutine
from threading import Event

import pytest
import tonio.colored as t

import goroutines as go


async def _noop() -> None:
    pass


@pytest.mark.tonio
@pytest.mark.parametrize("factory", [go.WaitGroup, go.ErrGroup])
async def test_group_without_errors(factory: type[go.WaitGroup]) -> None:
    group = factory()
    reference = weakref.ref(group)
    async with group:
        group.go(_noop())
        assert group._errors is None
    assert group._errors is None
    assert reference() is group


def test_reject_non_tonio_context_before_registering_children() -> None:
    async def main() -> None:
        async with go.WaitGroup():
            pytest.fail("entered a group outside TonIO")

    with pytest.raises(RuntimeError, match="TonIO"):
        asyncio.run(main())


@pytest.mark.tonio
@pytest.mark.parametrize("factory", [go.WaitGroup, go.ErrGroup])
async def test_single_use_group(factory: type[go.WaitGroup]) -> None:
    group = factory()

    def rejected() -> None:
        coro = _noop()
        with pytest.raises(RuntimeError, match="active"):
            group.go(coro)
        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED

    rejected()
    with pytest.raises(RuntimeError, match="inactive"):
        await group.__aexit__(None, None, None)
    done = t.Event()
    async with group:
        with pytest.raises(RuntimeError):
            async with group:
                pytest.fail("recursive entry")
        group.go(done.set)
    assert done.is_set()
    rejected()
    with pytest.raises(RuntimeError):
        async with group:
            pytest.fail("second entry")


@pytest.mark.tonio
async def test_bad_launch_only_closes_unstarted_coroutines() -> None:
    # Simulate an untyped caller that bypasses the overloads.
    def bad_calls(launch: Callable[..., None]) -> None:
        with pytest.raises(TypeError):
            launch(42)
        fresh = _noop()
        with pytest.raises(TypeError):
            launch(fresh, 1)
        assert inspect.getcoroutinestate(fresh) == inspect.CORO_CLOSED

    async with go.WaitGroup() as group:
        bad_calls(group.go)
        group.go(_noop)

    async def wait() -> None:
        await t.sleep(1)

    suspended = wait()
    try:
        suspended.send(None)
        with pytest.raises(RuntimeError):
            group.go(suspended)
        assert inspect.getcoroutinestate(suspended) == inspect.CORO_SUSPENDED
    finally:
        suspended.close()


@pytest.mark.tonio
async def test_rejected_spawn_closes_prepared_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coro = _noop()

    @inspect.markcoroutinefunction
    def prepare() -> Coroutine[object, None, None]:
        return coro

    def reject(*args: object, **kwargs: object) -> None:
        raise OSError("spawn rejected")

    async with go.WaitGroup() as group:
        monkeypatch.setattr(group._scope, "spawn", reject)
        with pytest.raises(OSError, match="spawn rejected"):
            group.go(prepare)
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED


@pytest.mark.tonio
async def test_exit_during_launch_rejects_instead_of_silently_losing_work() -> None:
    preparing = t.Event()
    release = Event()
    coro = _noop()

    @inspect.markcoroutinefunction
    def prepare() -> Coroutine[object, None, None]:
        preparing.set()
        assert release.wait(2)
        return coro

    try:
        async with go.WaitGroup() as group:
            submission = go.spawn(group.go, prepare)
            await preparing.wait(1)
            assert preparing.is_set()
    finally:
        release.set()
    with pytest.raises(RuntimeError, match="active"):
        await submission
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED


@pytest.mark.tonio
async def test_concurrent_callers_report_each_failure_once() -> None:
    async def fail(*, index: int) -> None:
        raise ValueError(index)

    async def submit(index: int) -> None:
        group.go(fail, index=index)

    with pytest.raises(ExceptionGroup) as errors:
        async with go.WaitGroup() as group:
            await go.batch(*(submit(i) for i in range(50)))
    assert sorted(e.args[0] for e in errors.value.exceptions) == list(range(50))


@pytest.mark.tonio
async def test_errgroup_first_failure_wins_and_late_children_never_start() -> None:
    ready, cancelled = t.Event(), t.Event()
    first = ValueError("first")
    ran: list[str] = []

    async def peer() -> None:
        ready.set()
        try:
            await t.sleep(2)
        except t.exceptions.CancelledError:
            cancelled.set()
            raise LookupError("cleanup") from None

    async def fail() -> None:
        await ready.wait()
        raise first

    async def late() -> None:
        ran.append("late")

    @inspect.markcoroutinefunction
    def late_factory() -> Coroutine[object, None, None]:
        raise AssertionError("prepared a job after cancellation")

    with pytest.raises(ValueError) as failure:
        async with go.ErrGroup() as group:
            group.go(peer)
            group.go(fail)
            await cancelled.wait(1)
            assert cancelled.is_set()
            coro = late()
            group.go(coro)
            group.go(late_factory)
    assert failure.value is first
    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
    assert not ran


@pytest.mark.tonio
@pytest.mark.parametrize("factory", [go.WaitGroup, go.ErrGroup])
@pytest.mark.parametrize("body_fails", [False, True])
async def test_group_does_not_retain_tracebacks(
    factory: type[go.WaitGroup], body_fails: bool
) -> None:
    class Failure(Exception):
        pass

    refs: list[weakref.ReferenceType[Failure]] = []
    started = t.Event()

    async def fail() -> None:
        error = Failure()
        refs.append(weakref.ref(error))
        started.set()
        raise error

    group = factory()
    expected = LookupError if body_fails else (Failure, ExceptionGroup)
    with pytest.raises(expected):
        async with group:
            group.go(fail)
            if body_fails:
                await started.wait()
                raise LookupError("body")
    await t.yield_now()
    gc.collect()
    assert refs[0]() is None


@pytest.mark.tonio
async def test_nested_body_cancellation_joins_children_before_unwinding() -> None:
    ready = t.Event()
    order: list[str] = []

    async def child() -> None:
        try:
            ready.set()
            await t.sleep(2)
            order.append("unexpected completion")
        finally:
            order.append("child")

    async def owner() -> None:
        try:
            async with go.WaitGroup() as group:
                group.go(child)
                await t.sleep(2)
        finally:
            order.append("owner")

    async with t.scope(immediate=True) as outer:
        outer.spawn(owner())
        await ready.wait(1)
        assert ready.is_set()
        outer.cancel()
    assert order == ["child", "owner"]
