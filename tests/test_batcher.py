import gc
import weakref
from threading import Event, Lock
from time import monotonic
from typing import assert_type

import pytest
import tonio.colored as t

import goroutines as go
from goroutines._batcher import Batcher, BatchFull


def _identity(items: list[int]) -> list[int]:
    return items


def test_batcher_rejects_invalid_limits() -> None:
    with pytest.raises(ValueError, match="size"):
        Batcher(_identity, size=0, delay=0, capacity=1)
    with pytest.raises(ValueError, match="capacity"):
        Batcher(_identity, size=1, delay=0, capacity=0)
    for delay in (-1, float("inf"), float("nan")):
        with pytest.raises(ValueError, match="delay"):
            Batcher(_identity, size=1, delay=delay, capacity=1)


async def _admitted[I, O](batcher: Batcher[I, O], count: int) -> None:
    # Starting a coroutine does not guarantee it has reached submit yet.
    deadline = monotonic() + 2
    while monotonic() < deadline:
        with batcher._lock:
            if batcher._count == count:
                return
        await t.sleep(0)
    pytest.fail("requests were not admitted")


@pytest.mark.tonio
async def test_inline_callback_runs_on_collector_worker() -> None:
    def convert(items: list[int]) -> list[str]:
        assert t.worker_kind() == "async"
        return list(map(str, items))

    async with go.Batcher(convert, size=1, delay=0, capacity=1, inline=True) as batcher:
        assert await batcher.submit(1) == "1"


@pytest.mark.tonio
async def test_size_flush_routes_each_output_to_its_caller() -> None:
    calls: list[list[int]] = []

    def convert(items: list[int]) -> list[str]:
        assert t.worker_kind() == "blocking"
        calls.append(items)
        return list(map(str, items))

    async with Batcher(convert, size=3, delay=60, capacity=3) as batcher:
        assert_type(batcher, Batcher[int, str])
        jobs = [go.spawn(batcher.submit(i)) for i in range(3)]
        assert [await job for job in jobs] == ["0", "1", "2"]
        assert len(calls) == 1
        assert sorted(calls[0]) == [0, 1, 2]


@pytest.mark.tonio
async def test_delay_and_normal_exit_flush_partial_batches() -> None:
    async with Batcher(_identity, size=2, delay=0.01, capacity=2) as timed:
        start = monotonic()
        assert await timed.submit(1) == 1
        assert monotonic() - start >= 0.01

    batcher = Batcher(_identity, size=3, delay=60, capacity=2)
    with pytest.raises(RuntimeError, match="active"):
        await batcher.submit(0)
    async with batcher:
        job = go.spawn(batcher.submit(2))
        await _admitted(batcher, 1)
    assert await job == 2
    with pytest.raises(RuntimeError, match="active"):
        await batcher.submit(3)
    with pytest.raises(RuntimeError):
        async with batcher:
            pytest.fail("reentered a batcher")


@pytest.mark.tonio
@pytest.mark.parametrize("size", [1, 3])
async def test_running_and_queued_requests_count_toward_capacity(size: int) -> None:
    started, release = t.Event(), Event()
    running = Lock()

    def slow(items: list[int]) -> list[int]:
        assert running.acquire(blocking=False)
        try:
            # A callback may consume its inputs. Even a partial batch must
            # stay closed and count against capacity until it returns.
            values = items.copy()
            items.clear()
            started.set()
            assert release.wait(3)
            return values
        finally:
            running.release()

    async with Batcher(slow, size=size, delay=0, capacity=2) as batcher:
        try:
            first = go.spawn(batcher.submit(1))
            await started.wait(1)
            assert started.is_set()
            second = go.spawn(batcher.submit(2))
            await _admitted(batcher, 2)
            with pytest.raises(BatchFull):
                await batcher.submit(3)
        finally:
            release.set()
        assert await first == 1
        assert await second == 2
        assert await batcher.submit(4) == 4


@pytest.mark.tonio
async def test_cancelling_first_submitter_does_not_cancel_batch() -> None:
    calls: list[list[int]] = []

    def record(items: list[int]) -> list[int]:
        calls.append(items)
        return items

    async with Batcher(record, size=2, delay=60, capacity=2) as batcher:
        async with t.scope(immediate=True) as caller:
            caller.spawn(batcher.submit(1))
            await _admitted(batcher, 1)
            caller.cancel()
        assert await batcher.submit(2) == 2
    assert calls == [[1, 2]]


@pytest.mark.tonio
async def test_callback_failures_apply_to_whole_batch_and_allow_retry() -> None:
    def process(items: list[int]) -> list[int]:
        if 1 in items:
            raise LookupError("missing")
        if 2 in items:
            return [2]
        return items

    async with Batcher(process, size=2, delay=60, capacity=2) as batcher:
        for item, error in [(1, LookupError), (2, ValueError)]:
            jobs = [go.spawn(batcher.submit(item)) for _ in range(2)]
            failures: list[Exception] = []
            for job in jobs:
                with pytest.raises(error) as caught:
                    await job
                failures.append(caught.value)
            assert failures[0] is not failures[1]
        retry = go.spawn(batcher.submit(3))
        assert await batcher.submit(4) == 4
        assert await retry == 3


@pytest.mark.tonio
async def test_body_failure_wakes_pending_callers() -> None:
    with pytest.raises(LookupError):
        async with Batcher(_identity, size=3, delay=60, capacity=3) as batcher:
            jobs = [go.spawn(batcher.submit(i)) for i in range(2)]
            await _admitted(batcher, 2)
            raise LookupError
    for job in jobs:
        with pytest.raises(RuntimeError, match="stopped"):
            await job


@pytest.mark.tonio
async def test_owner_cancellation_resolves_callers_and_joins_blocking_work() -> None:
    started, ready = t.Event(), t.Event()
    release, finished = Event(), Event()
    jobs: list[go.Handle[int]] = []

    def blocked(items: list[int]) -> list[int]:
        started.set()
        assert release.wait(3)
        finished.set()
        return items

    async def owner() -> None:
        async with Batcher(blocked, size=1, delay=0, capacity=2) as batcher:
            jobs.extend(go.spawn(batcher.submit(i)) for i in range(2))
            await started.wait()
            await _admitted(batcher, 2)
            ready.set()
            await t.Event().wait()

    async with t.scope(immediate=True) as scope:
        scope.spawn(owner())
        try:
            await ready.wait(2)
            assert ready.is_set()
            scope.cancel()
            for job in jobs:
                with pytest.raises(RuntimeError, match="stopped"):
                    await job
        finally:
            release.set()
    assert finished.is_set()


@pytest.mark.tonio
async def test_idle_collector_releases_completed_work() -> None:
    class Item:
        pass

    def identity(items: list[Item]) -> list[Item]:
        return items

    async with Batcher(identity, size=1, delay=0, capacity=1) as batcher:
        item = Item()
        ref = weakref.ref(item)
        assert await batcher.submit(item) is item
        del item
        deadline = monotonic() + 2
        while ref() is not None and monotonic() < deadline:
            await t.sleep(0.01)
            gc.collect()
        assert ref() is None
