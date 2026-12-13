from collections.abc import Awaitable
from typing import assert_type

import pytest
import tonio.colored as t

import goroutines as go

pytestmark = pytest.mark.tonio


@pytest.mark.parametrize("fail", [False, True])
@pytest.mark.parametrize("blocking", [False, True])
async def test_await_and_select_share_one_claim(fail: bool, blocking: bool) -> None:
    error = ValueError("child")
    start = t.Event()
    results: list[ValueError] = []
    failures: list[ValueError] = []
    rejected: list[str] = []

    def outcome() -> ValueError:
        assert t.worker_kind() == ("blocking" if blocking else "async")
        if fail:
            raise error
        return error

    async def produce() -> ValueError:
        await start.wait()
        return outcome()

    handle = go.spawn(outcome) if blocking else go.spawn(produce())
    assert_type(handle, go.Handle[ValueError])

    async def consume(index: int) -> None:
        await start.wait()
        try:
            if index % 2:
                _, value = await go.select(handle)
            else:
                value = await handle
        except ValueError as exc:
            failures.append(exc)
        except RuntimeError as exc:
            rejected.append(str(exc))
        else:
            results.append(value)

    consumers = go.batch(*(consume(i) for i in range(16)))
    start.set()
    await consumers
    assert failures == ([error] if fail else [])
    assert results == ([] if fail else [error])
    assert rejected == ["handle already joined"] * 15
    assert handle._done.is_set()


async def test_parked_handle_allocates_one_event_on_first_observation() -> None:
    started, release = t.Event(), t.Event()

    async def park() -> None:
        started.set()
        await release.wait()

    handle = go.spawn(park)
    try:
        await started.wait()
        assert handle._event is None
        done = handle._done
        assert not done.is_set()
    finally:
        release.set()
    assert await handle is None
    assert done is handle._done and done.is_set()
    with pytest.raises(RuntimeError, match="already joined"):
        await go.select(handle)


async def test_unobserved_completions_share_only_the_signal() -> None:
    published = go.Chan[None]()

    class ObservedHandle[T](go.Handle[T]):
        async def _run(self, work: Awaitable[T]) -> None:
            await super()._run(work)
            await published.send(None)

    async def produce(i: int) -> int:
        return i

    jobs = [ObservedHandle(produce(i)) for i in range(32)]
    for _ in jobs:
        await published.recv()
    assert all(job._done is jobs[0]._done for job in jobs)
    winner, value = await go.select(*jobs)
    assert winner == value
    for i, job in enumerate(jobs):
        if i == winner:
            with pytest.raises(RuntimeError, match="already joined"):
                await job
        else:
            assert await job == i


async def test_cancelled_join_cannot_claim_even_a_ready_result() -> None:
    value = t.exceptions.CancelledError()
    published, cancelled = t.Event(), t.Event()

    class ObservedHandle[T](go.Handle[T]):
        async def _run(self, work: Awaitable[T]) -> None:
            await super()._run(work)
            published.set()

    async def produce() -> BaseException:
        return value

    handle = ObservedHandle(produce())
    await published.wait()
    assert handle._done.is_set()

    async def join() -> None:
        scope.cancel()
        with pytest.raises(t.exceptions.CancelledError):
            await handle
        cancelled.set()

    async with t.scope(immediate=True) as scope:
        scope.spawn(join())
    assert cancelled.is_set()
    assert await handle is value
    with pytest.raises(RuntimeError, match="already joined"):
        await handle
