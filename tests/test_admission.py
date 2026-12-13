from collections.abc import AsyncGenerator, AsyncIterator, Iterator
from threading import Lock
from typing import assert_type

import pytest
import tonio.colored as t

import goroutines as go


@pytest.mark.tonio
async def test_try_send_distinguishes_full_and_closed() -> None:
    queue = go.Chan[int | None](1)
    assert assert_type(queue.try_send(None), bool)
    assert not queue.try_send(2)
    assert await queue.recv() is None
    assert queue.try_send(3)
    queue.close()
    with pytest.raises(go.ChannelClosed):
        queue.try_send(4)
    assert [item async for item in queue] == [3]

    unlimited = go.Chan[int]()
    for item in range(100):
        assert unlimited.try_send(item)
    unlimited.close()
    with pytest.raises(go.ChannelClosed):
        unlimited.try_send(100)
    assert [item async for item in unlimited] == list(range(100))


@pytest.mark.tonio
async def test_concurrent_offers_never_overfill_the_buffer() -> None:
    queue = go.Chan[int](31)
    accepted: list[int] = []

    def submit(start: int) -> None:
        for item in range(start, start + 100):
            if queue.try_send(item):
                accepted.append(item)

    async with go.WaitGroup() as senders:
        for start in range(0, 800, 100):
            senders.go(submit, start)
    queue.close()
    received = [item async for item in queue]
    assert len(accepted) == len(set(accepted)) == 31
    assert sorted(received) == sorted(accepted)


@pytest.mark.tonio
async def test_for_each_bounds_calls_and_source_read_ahead() -> None:
    limit = 3
    started = go.Chan[int]()
    release = t.Event()
    read: list[int] = []
    done: list[int] = []

    def items() -> Iterator[int]:
        for n in range(200):
            read.append(n)
            yield n

    async def work(item: int) -> None:
        await started.send(item)
        await release.wait()
        done.append(item)

    job = go.spawn(go.for_each(items(), work, limit=limit))
    try:
        first = [await go.select(started.recv(), timeout=2) for _ in range(limit)]
        assert sorted(n for _, n in first) == [0, 1, 2]
        with pytest.raises(TimeoutError):
            await go.select(started.recv(), timeout=0.01)
        # Workers, buffered items and one item in the producer's blocked send.
        assert len(read) <= 2 * limit + 1
    finally:
        release.set()
    assert await job is None
    assert sorted(done) == list(range(200))


@pytest.mark.tonio
async def test_for_each_stops_a_blocked_producer_on_failure() -> None:
    filled = t.Event()
    closed = t.Event()

    async def stream() -> AsyncGenerator[int]:
        try:
            yield 1
            yield 2
            filled.set()
            yield 3
            pytest.fail("producer read beyond a full queue")
        finally:
            closed.set()

    async def fail(item: int) -> None:
        assert item == 1
        await filled.wait()
        raise LookupError("failed item")

    source = stream()
    try:
        with pytest.raises(LookupError, match="failed item"):
            await go.select(go.for_each(source, fail, limit=1), timeout=2)
    finally:
        await source.aclose()
    assert closed.is_set()


@pytest.mark.tonio
async def test_for_each_source_error_joins_worker_cleanup() -> None:
    started = t.Event()
    stopped = t.Event()

    async def stream() -> AsyncIterator[int]:
        yield 1
        await started.wait()
        raise ValueError("input failed")

    async def consume(_: int) -> None:
        try:
            started.set()
            await t.Event().wait()
        finally:
            stopped.set()

    with pytest.raises(ValueError, match="input failed"):
        await go.select(go.for_each(stream(), consume, limit=2), timeout=2)
    assert stopped.is_set()


@pytest.mark.tonio
async def test_for_each_routes_sync_work_and_validates_limit() -> None:
    values: list[int] = []
    lock = Lock()

    def work(n: int) -> int:
        assert t.worker_kind() == "blocking"
        with lock:
            values.append(n)
        return n

    with pytest.raises(ValueError, match="positive"):
        await go.for_each(range(1), work, limit=0)
    await go.for_each(range(0), work, limit=1)
    assert not values
    await go.for_each(range(30), work, limit=4)
    assert sorted(values) == list(range(30))
