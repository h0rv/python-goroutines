from collections.abc import AsyncIterator, Iterator
from contextvars import ContextVar
from threading import Lock

import pytest
import tonio.colored as t

import goroutines as go


@pytest.mark.tonio
@pytest.mark.parametrize("limit", [1, 4, 11])
async def test_range_claims_once_and_bounds_active_calls(limit: int) -> None:
    items = range(2048, -17, -3)
    lock = Lock()
    release = t.Event()
    active = 0
    peak = 0
    done: list[int] = []

    async def work(item: int) -> int:
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
            if active == limit:
                release.set()
        await release.wait()
        await t.yield_now()
        with lock:
            done.append(item)
            active -= 1
        return item

    _, result = await go.select(go.for_each(items, work, limit=limit), timeout=3)
    assert result is None
    assert peak == limit and active == 0
    assert sorted(done, reverse=True) == list(items)


@pytest.mark.tonio
async def test_tuple_handles_none_duplicates_and_async_callable() -> None:
    seen: list[int | None] = []

    class Record:
        async def __call__(self, value: int | None) -> None:
            assert t.worker_kind() == "async"
            seen.append(value)

    await go.for_each((None, 7, None, 7), Record(), limit=9)
    assert len(seen) == 4 and seen.count(None) == seen.count(7) == 2


@pytest.mark.tonio
async def test_free_consumer_can_take_next_item_while_first_is_blocked() -> None:
    ready = t.Event()

    async def work(item: int) -> None:
        if item == 0:
            await ready.wait()
        elif item == 2:
            ready.set()

    await go.select(go.for_each(range(3), work, limit=2), timeout=2)
    assert ready.is_set()


@pytest.mark.tonio
async def test_immediate_callback_stops_at_first_failure() -> None:
    seen: list[int] = []

    async def work(item: int) -> None:
        seen.append(item)
        if item == 250:
            raise ValueError("stop here")

    with pytest.raises(ValueError, match="stop here"):
        await go.for_each(range(500), work, limit=1)
    assert seen == list(range(251))


@pytest.mark.tonio
async def test_first_error_cancels_and_joins_peer() -> None:
    started, cleaned = t.Event(), t.Event()
    failure = LookupError("callback failed")

    async def work(item: int) -> None:
        if item == 0:
            try:
                started.set()
                await t.Event().wait()
            finally:
                cleaned.set()
        else:
            await started.wait()
            raise failure

    with pytest.raises(LookupError) as caught:
        await go.select(go.for_each((0, 1, 2), work, limit=2), timeout=2)
    assert caught.value is failure
    assert cleaned.is_set()


@pytest.mark.tonio
async def test_parent_cancellation_joins_workers_and_handles_huge_range() -> None:
    started, cleaned = t.Event(), t.Event()

    async def work(_: int) -> None:
        try:
            started.set()
            await t.Event().wait()
        finally:
            cleaned.set()

    async with t.scope(immediate=True) as scope:
        scope.spawn(go.for_each(range(10**30), work, limit=1))
        await started.wait(2)
        scope.cancel()
    assert started.is_set() and cleaned.is_set()


@pytest.mark.tonio
async def test_immediate_callbacks_let_the_caller_cancel() -> None:
    started = t.Event()
    count = 0

    async def inline(i: int) -> None:
        nonlocal count
        count += 1
        if i == 0:
            started.set()

    async with t.scope(immediate=True) as scope:
        scope.spawn(go.for_each(range(100_000), inline, limit=1))
        await started.wait()
        scope.cancel()
    assert 0 < count < 100_000


@pytest.mark.tonio
async def test_generator_and_tuple_subclass_keep_one_producer_context() -> None:
    producer = ContextVar("producer", default=False)
    seen: list[int] = []

    def source() -> Iterator[int]:
        token = producer.set(True)
        try:
            for item in range(32):
                assert producer.get()
                yield item
        finally:
            producer.reset(token)

    class CustomTuple(tuple[int, ...]):
        def __iter__(self) -> Iterator[int]:
            return source()

    async def work(item: int) -> None:
        assert not producer.get()
        seen.append(item)
        await t.yield_now()

    for items in (source(), CustomTuple((99,))):
        seen.clear()
        await go.for_each(items, work, limit=3)
        assert sorted(seen) == list(range(32))


@pytest.mark.tonio
async def test_sync_callback_and_dual_protocol_source() -> None:
    seen: list[int] = []

    class Both:
        def __iter__(self) -> Iterator[int]:
            raise AssertionError("expected async iteration")

        async def __aiter__(self) -> AsyncIterator[int]:
            yield 1
            await t.yield_now()
            yield 2

    def work(item: int) -> None:
        assert t.worker_kind() == "blocking"
        seen.append(item)

    await go.for_each((0,), work, limit=2)
    await go.for_each(Both(), work, limit=2)
    assert sorted(seen) == [0, 1, 2]
