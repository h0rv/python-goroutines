from collections.abc import AsyncIterable, Awaitable, Callable, Iterable, Iterator
from threading import Lock
from typing import Final

import tonio.colored as t

from ._channel import Chan
from ._groups import ErrGroup
from ._runtime import _async_callable, _dispatch

# An async callback can return without ever suspending.
_CHECKPOINT_INTERVAL: Final = 64


async def _pull[T](
    source: Iterator[T], fn: Callable[[T], Awaitable[object]], limit: int
) -> None:
    """Claim one item per free consumer, only from built-in range/tuple iterators."""
    lock = Lock()
    stopped = False

    async def consume() -> None:
        nonlocal stopped
        try:
            while True:
                for _ in range(_CHECKPOINT_INTERVAL):
                    # Only advance a built-in cursor under the lock. No user code
                    # or suspension here, even on free-threaded Python.
                    with lock:
                        if stopped:
                            return
                        try:
                            item = next(source)
                        except StopIteration:
                            return
                    await fn(item)
                # A local yield can run this consumer again before its caller.
                # A timer lets a waiting caller cancel even on one worker.
                await t.sleep(0)
        except BaseException:
            # Other callbacks may not suspend to observe ErrGroup cancellation.
            with lock:
                stopped = True
            raise

    async with ErrGroup() as group:
        for _ in range(limit):
            group.go(consume())


async def for_each[T](
    items: Iterable[T] | AsyncIterable[T], fn: Callable[[T], object], *, limit: int
) -> None:
    """Process a stream with at most limit calls in flight and limit queued items.

    Discard results. Stop on the first failure, including a failure reading the
    source. The caller owns the source. Iterating it must not block a worker.
    """
    if limit < 1:
        raise ValueError("limit must be positive")
    # Subclasses can override iteration. Keep one producer for those and for
    # all user-defined sources. Awaitable callables still need _dispatch's check.
    if (
        (type(items) is range or type(items) is tuple)
        and items
        and not isinstance(fn, Awaitable)
        and _async_callable(fn)
    ):
        await _pull(iter(items), fn, limit)
        return

    queue = Chan[T](limit)

    async def produce() -> None:
        async with queue:
            if isinstance(items, AsyncIterable):
                async for item in items:
                    await queue.send(item)
            else:
                for item in items:
                    await queue.send(item)

    async def consume() -> None:
        async for item in queue:
            await _dispatch(fn, (item,), {})

    # A failed consumer must also cancel a producer waiting for a free slot.
    async with ErrGroup() as group:
        for _ in range(limit):
            group.go(consume())
        group.go(produce())
