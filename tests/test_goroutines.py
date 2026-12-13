import subprocess
import sys
from collections.abc import Awaitable, Coroutine
from threading import get_ident
from time import monotonic
from typing import assert_type

import pytest
import tonio.colored as t

import goroutines as go


@pytest.mark.tonio
async def test_batch_joins_all_jobs_before_raising() -> None:
    done: list[int] = []

    async def job(index: int) -> int:
        if index == 1:
            raise ValueError("failed job")
        await t.yield_now()
        done.append(index)
        return index

    with pytest.raises(ExceptionGroup) as error:
        await go.batch(job(0), job(1), job(2))
    assert sorted(done) == [0, 2]
    assert len(error.value.exceptions) == 1
    assert isinstance(error.value.exceptions[0], ValueError)
    batch = go.batch(job(3))
    assert_type(batch, Awaitable[None])
    assert await batch is None
    assert done[-1] == 3
    assert await go.batch() is None


@pytest.mark.tonio
async def test_cancelling_batch_wait_leaves_children_running() -> None:
    started = t.Event()
    release = t.Event()
    finished = t.Event()

    async def child() -> None:
        started.set()
        await release.wait()
        finished.set()

    async def wait_for_batch() -> None:
        await go.batch(child())

    async def wait_for_start() -> None:
        await started.wait()

    try:
        winner, _ = await go.select(wait_for_batch(), wait_for_start(), timeout=1)
        assert winner == 1
        assert not finished.is_set()
    finally:
        release.set()
    await go.select(finished.wait(), timeout=1)


@pytest.mark.tonio
async def test_routing_and_detach() -> None:
    assert sys._is_gil_enabled() is False
    started = go.Chan[int]()

    async def async_job(*, x: int) -> int:
        await started.send(get_ident())
        return x

    def sync_job(x: int, *, offset: int) -> tuple[int, int]:
        return get_ident(), x + offset

    first = go.spawn(async_job, x=3)
    assert_type(first, go.Handle[int])
    second = go.spawn(async_job(x=4))
    assert_type(second, go.Handle[int])
    assert_type(started.recv(), Awaitable[int])
    go.detach(async_job, x=5)
    async_ids = {await started.recv() for _ in range(3)}
    blocking = go.spawn(sync_job, 10, offset=2)
    assert_type(blocking, go.Handle[tuple[int, int]])
    blocking_id, value = await blocking
    assert blocking_id not in async_ids
    assert await first == 3
    assert await second == 4
    assert value == 12
    with pytest.raises(ZeroDivisionError):
        await go.spawn(lambda: 1 / 0)


@pytest.mark.tonio
async def test_handle_distinguishes_returned_and_raised_exceptions() -> None:
    failure = ExceptionGroup("inner", [ValueError("bad"), LookupError("missing")])

    async def job(*, fail: bool) -> ExceptionGroup[Exception]:
        if fail:
            raise failure
        return failure

    result = go.spawn(job, fail=False)
    assert await result is failure
    with pytest.raises(RuntimeError, match="already joined"):
        await result
    with pytest.raises(ExceptionGroup) as raised:
        await go.select(go.spawn(job, fail=True), timeout=1)
    assert raised.value is failure


@pytest.mark.tonio
async def test_handle_reports_base_exception_on_first_join() -> None:
    class StopJob(BaseException):
        pass

    failure = StopJob("child stopped")

    async def stop() -> None:
        raise failure

    handle = go.spawn(stop)
    with pytest.raises(StopJob) as raised:
        await handle
    assert raised.value is failure
    with pytest.raises(RuntimeError, match="already joined"):
        await handle


@pytest.mark.tonio
async def test_concurrent_joins_consume_one_result() -> None:
    release = t.Event()
    results: list[int] = []
    errors: list[RuntimeError] = []

    async def produce() -> int:
        await release.wait()
        return 42

    handle = go.spawn(produce())

    async def consume() -> None:
        try:
            results.append(await handle)
        except RuntimeError as exc:
            errors.append(exc)

    both = go.batch(consume(), consume())
    release.set()
    await both
    assert results == [42]
    assert [str(error) for error in errors] == ["handle already joined"]


@pytest.mark.tonio
async def test_mpmc_backpressure_and_drain() -> None:
    items = go.Chan[int](2)
    blocked = go.Chan[int]()
    finished = go.Chan[int]()
    await items.send(-2)
    await items.send(-1)

    async def produce(start: int) -> None:
        await blocked.send(start)
        for n in range(start, start + 100):
            await items.send(n)
        await finished.send(start)

    async def consume() -> list[int]:
        return [n async for n in items]

    async with items, go.WaitGroup() as producers:
        producers.go(produce, 0)
        producers.go(produce, 100)
        assert {await blocked.recv(), await blocked.recv()} == {0, 100}
        with pytest.raises(TimeoutError):
            await go.select(finished.recv(), timeout=0.01)
        a, b = go.spawn(consume), go.spawn(consume)
    assert sorted(await a + await b) == list(range(-2, 200))
    with pytest.raises(go.ChannelClosed):
        await items.recv()
    with pytest.raises(go.ChannelClosed):
        await items.send(1)


@pytest.mark.tonio
@pytest.mark.parametrize("size", [0, 2])
async def test_close_and_iteration(size: int) -> None:
    async with go.Chan[int | None](size) as items:
        await items.send(None)
        await items.send(42)
    assert [x async for x in items] == [None, 42]
    with pytest.raises(go.ChannelClosed):
        await go.select(items.recv())
    with pytest.raises(go.ChannelClosed):
        await items.send(3)


@pytest.mark.tonio
async def test_close_wakes_blocked_sender() -> None:
    items = go.Chan[int](1)
    await items.send(1)
    pending = go.spawn(items.send, 2)
    await t.sleep(0.005)
    items.close()
    with pytest.raises(go.ChannelClosed):
        await pending
    assert [x async for x in items] == [1]


@pytest.mark.tonio
async def test_errgroup_cancels_during_body_and_joins() -> None:
    started = go.Chan[None]()
    cleaned = go.Chan[None]()

    async def slow() -> None:
        try:
            await started.send(None)
            await t.sleep(10)
        finally:
            cleaned.close()

    async def fail() -> None:
        await started.recv()
        raise ValueError("failed")

    before = monotonic()
    with pytest.raises(ValueError, match="failed"):
        async with go.ErrGroup() as group:
            group.go(slow)
            group.go(fail)
            with pytest.raises(go.ChannelClosed):
                await go.select(cleaned.recv(), timeout=1)
    assert monotonic() - before < 2


@pytest.mark.tonio
async def test_errgroup_failure_during_join() -> None:
    async def fail() -> None:
        await t.sleep(0.005)
        raise LookupError

    before = monotonic()
    with pytest.raises(LookupError):
        async with go.ErrGroup() as group:
            group.go(t.sleep(10))
            group.go(fail)
    assert monotonic() - before < 2


@pytest.mark.tonio
async def test_errgroup_body_failure_joins_cleanup() -> None:
    started = go.Chan[None]()
    cleaned: list[bool] = []

    async def slow() -> None:
        try:
            await started.send(None)
            await t.sleep(10)
        finally:
            cleaned.append(True)

    with pytest.raises(LookupError):
        async with go.ErrGroup() as group:
            group.go(slow())
            await started.recv()
            raise LookupError
    assert cleaned == [True]


@pytest.mark.tonio
async def test_waitgroup_keeps_siblings_running() -> None:
    complete: list[int] = []

    async def finish() -> None:
        await t.sleep(0.01)
        complete.append(42)

    with pytest.raises(ExceptionGroup) as errors:
        async with go.WaitGroup() as group:
            group.go(int, "oops")
            group.go(finish)
            group.go(lambda: 1 / 0)
    assert complete == [42]
    assert {type(e) for e in errors.value.exceptions} == {ValueError, ZeroDivisionError}


@pytest.mark.tonio
async def test_select_joins_loser_on_success_and_timeout() -> None:
    started = go.Chan[None]()
    cleaned: list[int] = []

    async def slow(n: int) -> int:
        try:
            await started.send(None)
            await t.sleep(10)
            return n
        finally:
            cleaned.append(n)

    async def fast() -> int:
        await started.recv()
        return 99

    assert await go.select(go.spawn(slow, 1), fast(), timeout=1) == (1, 99)
    assert cleaned == [1]
    other = go.spawn(slow, 2)
    await started.recv()
    with pytest.raises(TimeoutError):
        await go.select(other, timeout=0.005)
    assert cleaned == [1, 2]


@pytest.mark.tonio
@pytest.mark.parametrize("size", [0, 1])
async def test_select_does_not_steal_or_strand_messages(size: int) -> None:
    left, right = go.Chan[int](size), go.Chan[int](size)
    for _ in range(4):
        with pytest.raises(TimeoutError):
            await go.select(left.recv(), right.recv(), timeout=0.002)
    await left.send(1)
    await right.send(2)
    index, value = await go.select(left.recv(), right.recv())
    assert value == index + 1
    loser = [right, left][index]
    assert await go.select(loser.recv(), timeout=1) == (0, 3 - value)
    # A later receiver must wake on a single new send, without a second send.
    pending = go.spawn(left.recv())
    await t.sleep(0.005)
    await left.send(3)
    assert await go.select(pending, timeout=1) == (0, 3)


@pytest.mark.tonio
async def test_cancel_full_send_does_not_enqueue_it() -> None:
    ch = go.Chan[int](1)
    await ch.send(1)
    with pytest.raises(TimeoutError):
        await go.select(ch.send(2), timeout=0.005)
    ch.close()
    assert [n async for n in ch] == [1]


@pytest.mark.tonio
async def test_nested_failure_cancels_joining_pipeline() -> None:
    entered = go.Chan[None]()
    finished: list[str] = []

    async def worker() -> None:
        try:
            await entered.send(None)
            await t.sleep(10)
        finally:
            finished.append("worker")

    async def stage() -> None:
        try:
            async with go.WaitGroup() as inner:
                inner.go(worker)
        finally:
            finished.append("stage")

    async def fail() -> None:
        await entered.recv()
        raise OSError("source failed")

    with pytest.raises(OSError, match="source failed"):
        async with go.ErrGroup() as outer:
            outer.go(stage)
            outer.go(fail)
    assert finished == ["worker", "stage"]


@pytest.mark.tonio
async def test_mixed_channel_task_selection_and_type() -> None:
    items = go.Chan[int](1)
    await items.send(11)

    async def slow() -> int:
        await t.sleep(10)
        return -1

    result = await go.select(items.recv(), slow(), timeout=1)
    assert_type(result, tuple[int, int])
    assert result == (0, 11)
    task = go.spawn(int, "42")
    assert await go.select(items.recv(), task, timeout=1) == (1, 42)
    assert await go.select(go.spawn(lambda: None), timeout=1) == (0, None)


def test_run_rejects_gil_before_starting() -> None:
    subprocess.run(
        [sys.executable, "-X", "gil=1", __file__, "gil"], check=True, timeout=10
    )


def test_run_and_block_on_in_isolated_process() -> None:
    subprocess.run([sys.executable, __file__, "runtime"], check=True, timeout=10)


def test_run_reserves_main_thread_under_load() -> None:
    subprocess.run([sys.executable, __file__, "workers"], check=True, timeout=12)


def _exercise_workers() -> None:
    from threading import Barrier, Thread, main_thread

    poller = get_ident()
    assert poller == main_thread().ident
    workers = Barrier(4, timeout=3)
    started: list[int] = []

    async def rendezvous() -> None:
        assert t.worker_kind() == "async"
        started.append(get_ident())
        # Deliberately occupy every worker. The last arrival frees them all.
        workers.wait()
        await t.yield_now()
        assert t.worker_kind() == "async" and get_ident() != poller

    async def main() -> None:
        assert get_ident() != poller and t.worker_kind() == "async"
        async with go.WaitGroup() as group:
            for _ in range(4):
                group.go(rendezvous)
        assert len(set(started)) == 4 and poller not in started
        assert await go.spawn(t.worker_kind) == "blocking"
        assert await go.spawn(get_ident) not in {*started, poller}

    def entry() -> Coroutine[object, None, None]:
        assert get_ident() != poller and t.worker_kind() == "async"
        return main()

    rejected: list[bool] = []

    def wrong_thread() -> None:
        with pytest.raises(RuntimeError, match="main thread"):
            go.run(entry)
        rejected.append(True)

    thread = Thread(target=wrong_thread)
    thread.start()
    thread.join(3)
    assert rejected == [True]
    go.run(entry, threads=4)


async def _exercise_runtime() -> int:
    from threading import Thread

    async def answer() -> int:
        return 42

    def misuse() -> None:
        with pytest.raises(RuntimeError, match="worker"):
            go.block_on(answer())

    misuse()
    await go.spawn(misuse)
    results: list[int] = []
    thread = Thread(target=lambda: results.append(go.block_on(answer())))
    thread.start()
    await go.spawn(thread.join, 2)
    assert results == [42]
    return 1


if __name__ == "__main__":
    if sys.argv[1] == "workers":
        _exercise_workers()
    elif sys.argv[1] == "gil":
        with pytest.raises(RuntimeError, match="GIL disabled"):
            go.run(_exercise_runtime)
    else:
        assert go.run(_exercise_runtime, threads=1, blocking_threads=1) == 1
