from collections.abc import Callable, Coroutine, Generator
from functools import partial
from inspect import markcoroutinefunction

import pytest
import tonio.colored as t

import goroutines as go


@pytest.mark.tonio
async def test_callable_dispatch_preserves_async_wrappers_and_keywords() -> None:
    class Job:
        async def __call__(self, n: int, *, fn: int) -> int:
            assert t.worker_kind() == "async"
            return n + fn

    job = Job()

    @markcoroutinefunction
    def prepare(n: int) -> Coroutine[object, None, int]:
        return job(n, fn=3)

    assert await go.spawn(job, 1, fn=2) == 3
    assert await go.spawn(partial(job.__call__, 2), fn=3) == 5
    assert await go.spawn(prepare, 4) == 7


@pytest.mark.tonio
async def test_detach_awaits_custom_awaitable_without_calling_it() -> None:
    done = t.Event()

    class Job:
        def __await__(self) -> Generator[object]:
            return self.finish().__await__()

        async def finish(self) -> None:
            await t.yield_now()
            done.set()

        def __call__(self) -> None:
            raise AssertionError("expected await, not a call")

    go.detach(Job())
    await done.wait(1)
    assert done.is_set()


@pytest.mark.tonio
@pytest.mark.parametrize("launch", [go.spawn, go.detach])
async def test_launch_rejects_extra_arguments_without_scheduling(
    launch: Callable[..., object],
) -> None:
    async def job() -> int:
        return 42

    work = job()
    with pytest.raises(TypeError, match="no extra arguments"):
        launch(work, 1)
    with pytest.raises(TypeError, match="no extra arguments"):
        launch(work, fn=1)
    assert await work == 42


@pytest.mark.tonio
async def test_cancelling_a_join_aborts_the_job_but_leaves_its_outcome() -> None:
    started = t.Event()
    joining = t.Event()
    stopped = t.Event()

    async def child() -> None:
        try:
            started.set()
            await t.sleep(5)
        finally:
            stopped.set()

    handle = go.spawn(child())

    async def join() -> None:
        joining.set()
        await handle

    async with t.scope(immediate=True) as scope:
        scope.spawn(join())
        await started.wait(1)
        await joining.wait(1)
        assert started.is_set() and joining.is_set()
        scope.cancel()

    await stopped.wait(1)
    assert stopped.is_set()
    with pytest.raises(t.exceptions.CancelledError):
        await handle
    with pytest.raises(RuntimeError, match="already joined"):
        await handle
